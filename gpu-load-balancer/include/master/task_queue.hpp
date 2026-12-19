#pragma once
#include "gpu_lb.pb.h"
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

class TaskQueue {
public:
    struct Assignment {
        gpu::lb::v1::Subtask task;
        std::string client_id;
        std::string assignment_id;
        std::string gpu_client_id;
        std::string gpu_device_id;
        uint64_t lease_expiry_ms = 0;
        gpu::lb::v1::TaskStatus status = gpu::lb::v1::TASK_STATUS_PENDING;
    };

    std::vector<gpu::lb::v1::RejectedTask> enqueue(const gpu::lb::v1::AssignTasksRequest& request,
                                                   std::vector<std::string>& accepted);
    bool hasAssignment(const std::string& task_id, const std::string& assignment_id) const;
    std::optional<Assignment> pull(const gpu::lb::v1::ClientInfo& client);
    bool acknowledge(const std::string& client_id, const std::string& task_id, bool accepted,
                     const std::string& reason, std::string& message);
    bool complete(const std::string& client_id, const std::string& task_id,
                  gpu::lb::v1::TaskStatus status, std::string& message);
    size_t pendingCount() const;
    std::optional<Assignment> getAssignment(const std::string& task_id) const;
    std::vector<Assignment> expireUnacknowledged();

private:
    std::vector<Assignment> expireUnacknowledgedLocked(uint64_t now_ms);
    mutable std::mutex mutex_;
    std::vector<std::string> pending_;
    std::unordered_map<std::string, Assignment> tasks_;
    std::unordered_map<std::string, size_t> active_by_client_;
};
