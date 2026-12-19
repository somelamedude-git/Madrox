#include "master/task_queue.hpp"
#include <algorithm>
#include <utility>
#include <chrono>

namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
}

std::vector<TaskQueue::Assignment> TaskQueue::expireUnacknowledgedLocked(uint64_t now_ms) {
    std::vector<Assignment> expired;
    for (auto& [taskId, assignment] : tasks_) {
        if ((assignment.status != gpu::lb::v1::TASK_STATUS_ASSIGNED &&
             assignment.status != gpu::lb::v1::TASK_STATUS_PENDING) ||
            !assignment.lease_expiry_ms || assignment.lease_expiry_ms > now_ms) continue;
        auto active = active_by_client_.find(assignment.client_id);
        if (active != active_by_client_.end() && active->second) --active->second;
        std::erase(pending_, taskId);
        assignment.status = gpu::lb::v1::TASK_STATUS_REJECTED;
        expired.push_back(assignment);
        assignment.client_id.clear();
        assignment.lease_expiry_ms = 0;
    }
    return expired;
}

std::vector<gpu::lb::v1::RejectedTask> TaskQueue::enqueue(
    const gpu::lb::v1::AssignTasksRequest& request, std::vector<std::string>& accepted) {
    std::lock_guard lock(mutex_);
    std::vector<gpu::lb::v1::RejectedTask> rejected;
    for (const auto& task : request.subtasks()) {
        const std::string taskAssignmentId = task.assignment_id().empty()
            ? request.assignment_id() : task.assignment_id();
        gpu::lb::v1::RejectedTask rejection;
        if (task.task_id().empty()) {
            rejection.set_task_id(task.task_id());
            rejection.set_reason("task_id is empty");
            rejected.push_back(rejection);
        } else if (tasks_.contains(task.task_id()) &&
                   tasks_.at(task.task_id()).status == gpu::lb::v1::TASK_STATUS_REJECTED &&
                   tasks_.at(task.task_id()).assignment_id != taskAssignmentId) {
            Assignment assignment;
            assignment.task = task;
            assignment.assignment_id = taskAssignmentId;
            assignment.lease_expiry_ms = request.lease_expiry_ms();
            tasks_[task.task_id()] = std::move(assignment);
            pending_.push_back(task.task_id());
            accepted.push_back(task.task_id());
        } else if (tasks_.contains(task.task_id())) {
            const auto& existing = tasks_.at(task.task_id());
            if (existing.assignment_id == taskAssignmentId &&
                existing.status != gpu::lb::v1::TASK_STATUS_REJECTED &&
                existing.task.SerializeAsString() == task.SerializeAsString()) {
                accepted.push_back(task.task_id());
            } else {
                rejection.set_task_id(task.task_id());
                rejection.set_reason("duplicate task_id belongs to another assignment");
                rejected.push_back(rejection);
            }
        } else {
            Assignment assignment;
            assignment.task = task;
            assignment.assignment_id = taskAssignmentId;
            assignment.lease_expiry_ms = request.lease_expiry_ms();
            tasks_.emplace(task.task_id(), std::move(assignment));
            pending_.push_back(task.task_id());
            accepted.push_back(task.task_id());
        }
    }
    return rejected;
}

bool TaskQueue::hasAssignment(const std::string& task_id, const std::string& assignment_id) const {
    std::lock_guard lock(mutex_);
    auto it = tasks_.find(task_id);
    return it != tasks_.end() && it->second.assignment_id == assignment_id;
}

std::optional<TaskQueue::Assignment> TaskQueue::pull(const gpu::lb::v1::ClientInfo& client) {
    std::lock_guard lock(mutex_);
    auto& active = active_by_client_[client.client_id()];
    if (active >= static_cast<size_t>(client.gpus_size())) return std::nullopt;
    for (auto pending = pending_.begin(); pending != pending_.end(); ++pending) {
        auto it = tasks_.find(*pending);
        if (it == tasks_.end() || it->second.status != gpu::lb::v1::TASK_STATUS_PENDING) continue;
        const auto& task = it->second.task;
        if (!task.assigned_gpu_device_id().empty()) {
            bool pinnedGpuFound = false;
            for (const auto& gpu : client.gpus())
                if (gpu.device_id() == task.assigned_gpu_device_id() &&
                    client.client_id() == task.assigned_gpu_client_id() && gpu.free_memory_bytes() > 0)
                    pinnedGpuFound = true;
            if (!pinnedGpuFound) continue;
        }
        if (task.has_requirements()) {
            const auto& req = task.requirements();
            if (client.available_cpu_cores() < req.minimum_cpu_cores() ||
                client.available_ram_bytes() < req.minimum_ram_bytes()) continue;
            bool gpu_match = false;
            for (const auto& gpu : client.gpus()) {
                if (!it->second.task.assigned_gpu_device_id().empty() &&
                    (gpu.device_id() != it->second.task.assigned_gpu_device_id() ||
                     client.client_id() != it->second.task.assigned_gpu_client_id())) continue;
                if (gpu.free_memory_bytes() == 0 || gpu.free_memory_bytes() < req.minimum_gpu_memory_bytes()) continue;
                if (gpu.compute_capability_major() < req.minimum_compute_capability_major()) continue;
                if (gpu.compute_capability_major() == req.minimum_compute_capability_major() &&
                    gpu.compute_capability_minor() < req.minimum_compute_capability_minor()) continue;
                bool backend_match = req.supported_backends_size() == 0;
                for (auto backend : req.supported_backends())
                    if (backend == gpu.backend()) backend_match = true;
                if (backend_match) { gpu_match = true; break; }
            }
            if (!gpu_match) continue;
        }
        auto id = *pending;
        pending_.erase(pending);
        it->second.client_id = client.client_id();
        it->second.status = gpu::lb::v1::TASK_STATUS_ASSIGNED;
        ++active;
        return it->second;
    }
    return std::nullopt;
}

bool TaskQueue::acknowledge(const std::string& client_id, const std::string& task_id,
                            bool accepted, const std::string& reason, std::string& message) {
    std::lock_guard lock(mutex_);
    auto it = tasks_.find(task_id);
    if (it == tasks_.end() || it->second.client_id != client_id ||
        it->second.status != gpu::lb::v1::TASK_STATUS_ASSIGNED) {
        message = "task not assigned to this client";
        return false;
    }
    if (accepted) {
        it->second.status = gpu::lb::v1::TASK_STATUS_RUNNING;
        message = "task acknowledged";
    } else {
        auto active = active_by_client_.find(client_id);
        if (active != active_by_client_.end() && active->second) --active->second;
        it->second.status = gpu::lb::v1::TASK_STATUS_REJECTED;
        it->second.client_id.clear();
        it->second.lease_expiry_ms = 0;
        message = reason.empty() ? "task rejection recorded; Supermaster will requeue" : reason;
    }
    return true;
}

bool TaskQueue::complete(const std::string& client_id, const std::string& task_id,
                         gpu::lb::v1::TaskStatus status, std::string& message) {
    std::lock_guard lock(mutex_);
    auto it = tasks_.find(task_id);
    if (it != tasks_.end() && it->second.client_id == client_id &&
        it->second.status == status &&
        (status == gpu::lb::v1::TASK_STATUS_COMPLETED || status == gpu::lb::v1::TASK_STATUS_FAILED)) {
        message = "result already recorded locally";
        return true;
    }
    if (it == tasks_.end() || it->second.client_id != client_id ||
        it->second.status != gpu::lb::v1::TASK_STATUS_RUNNING) {
        message = "task is not running on this client";
        return false;
    }
    if (status != gpu::lb::v1::TASK_STATUS_COMPLETED && status != gpu::lb::v1::TASK_STATUS_FAILED) {
        message = "result status must be COMPLETED or FAILED";
        return false;
    }
    it->second.status = status;
    auto active = active_by_client_.find(client_id);
    if (active != active_by_client_.end() && active->second) --active->second;
    message = "result recorded";
    return true;
}

size_t TaskQueue::pendingCount() const {
    std::lock_guard lock(mutex_);
    return pending_.size();
}

std::optional<TaskQueue::Assignment> TaskQueue::getAssignment(const std::string& task_id) const {
    std::lock_guard lock(mutex_);
    auto it = tasks_.find(task_id);
    if (it == tasks_.end()) return std::nullopt;
    return it->second;
}

std::vector<TaskQueue::Assignment> TaskQueue::expireUnacknowledged() {
    std::lock_guard lock(mutex_);
    return expireUnacknowledgedLocked(nowMs());
}
