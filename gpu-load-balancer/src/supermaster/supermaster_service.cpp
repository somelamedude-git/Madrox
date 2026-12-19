#include <grpcpp/grpcpp.h>
#include "supermaster/supermaster_service.hpp"
#include "supermaster/dispatch_worker_pool.hpp"
#include <chrono>
#include <algorithm>
#include <iostream>
#include <random>
#include <unordered_set>
#include <deque>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>
#include <cstdint>

#include <utility>
namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
std::string makeLease(const std::string& id) { return "lease-" + id + "-" + std::to_string(nowMs()); }
}

SupermasterServiceImpl::SupermasterServiceImpl(PostgresStore& store)
    : store_(store), registry_(store), health_(registry_), resources_(registry_), queue_(store), selector_(registry_),
      dispatcher_(&SupermasterServiceImpl::dispatchLoop, this) {}

SupermasterServiceImpl::~SupermasterServiceImpl() {
    running_ = false;
    if (dispatcher_.joinable()) dispatcher_.join();
}

grpc::Status SupermasterServiceImpl::RegisterMaster(grpc::ServerContext*,
    const gpu::lb::v1::RegisterMasterRequest* req, gpu::lb::v1::RegisterMasterResponse* res) {
    if (!req->has_master() || req->master().master_id().empty())
        return {grpc::StatusCode::INVALID_ARGUMENT, "master information required"};
    std::string lease = makeLease(req->master().master_id()), message;
    if (!registry_.registerMaster(req->master(), lease, message)) {
        res->set_accepted(false); res->set_message(message); return grpc::Status::OK;
    }
    res->set_accepted(true);
    res->set_master_id(req->master().master_id());
    res->set_lease_id(lease);
    res->set_heartbeat_interval_ms(3000);
    res->set_message("registered");
    std::cout << "[Supermaster] registered " << req->master().master_id()
              << " endpoint=" << req->master().endpoint() << '\n';
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::MasterHeartbeat(grpc::ServerContext*,
    const gpu::lb::v1::MasterHeartbeatRequest* req, gpu::lb::v1::MasterHeartbeatResponse* res) {
    bool ok = registry_.heartbeat(req->master_id(), req->lease_id(), req->sequence_number());
    res->set_accepted(ok);
    res->set_next_heartbeat_ms(3000);
    res->set_message(ok ? "heartbeat accepted" : "unknown master, invalid lease, or stale sequence");
    if (ok) {
        std::cout << "[Supermaster] heartbeat received from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    } else {
        std::cerr << "[Supermaster] rejected heartbeat from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportResources(grpc::ServerContext*,
    const gpu::lb::v1::ResourceReportRequest* req, gpu::lb::v1::ResourceReportResponse* res) {
    bool ok = resources_.update(*req, req->lease_id());
    res->set_accepted(ok);
    res->set_message(ok ? "resource report accepted" : "invalid lease or stale resource report");
    if (ok) {
        std::cout << "[Supermaster] resource report received from " << req->master_id()
                  << " | GPU slots=" << req->available_slots() << "/" << req->total_slots()
                  << " | free GPU memory="
                  << req->available_gpu_memory_bytes() / (1024 * 1024)
                  << " MiB | average utilization=" << req->average_gpu_utilization()
                  << "% | connected clients=" << req->connected_clients()
                  << " | CPU=" << req->available_cpu_cores() << "/" << req->total_cpu_cores()
                  << " | RAM=" << req->available_ram_bytes() / (1024 * 1024)
                  << "/" << req->total_ram_bytes() / (1024 * 1024) << " MiB\n";
    } else {
        std::cerr << "[Supermaster] rejected resource report from " << req->master_id()
                  << " | sequence=" << req->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportTaskCompletion(grpc::ServerContext*,
    const gpu::lb::v1::ReportTaskCompletionRequest* req, gpu::lb::v1::ReportTaskCompletionResponse* res) {
    auto record = registry_.get(req->master_id());
    auto outcome = record ? store_.completeTask(*req) : std::nullopt;
    bool ok = outcome.has_value();
    if (ok && outcome->released) {
        const auto& reservation = outcome->reservation;
        registry_.release(req->master_id(), reservation.slots, reservation.gpu_memory_bytes,
                          reservation.cpu_cores, reservation.ram_bytes,
                          reservation.gpu_client_id, reservation.gpu_device_id);
    }
    res->set_accepted(ok);
    res->set_message(ok ? (outcome->released ? "completion recorded; all reserved resources released"
                                             : "duplicate completion; reservation was already released")
                        : "unknown assignment or invalid completion");
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::ReportTaskRejection(grpc::ServerContext*,
    const gpu::lb::v1::ReportTaskRejectionRequest* req,
    gpu::lb::v1::ReportTaskRejectionResponse* res) {
    auto recovered = store_.rejectTask(*req);
    if (!recovered) {
        res->set_accepted(false);
        res->set_message("unknown task assignment or rejection is not valid");
        return grpc::Status::OK;
    }
    if (recovered->changed) {
        const auto& reservation = recovered->reservation;
        registry_.release(req->master_id(), reservation.slots, reservation.gpu_memory_bytes,
                          reservation.cpu_cores, reservation.ram_bytes,
                          reservation.gpu_client_id, reservation.gpu_device_id);
        auto task = recovered->task;
        task.clear_assigned_gpu_client_id();
        task.clear_assigned_gpu_device_id();
        task.clear_assignment_id();
        queue_.requeue(task);
    }
    res->set_accepted(true);
    res->set_message(recovered->changed ? "rejection recorded; reservation released and task requeued"
                                        : "duplicate rejection; task was already requeued");
    return grpc::Status::OK;
}

grpc::Status SupermasterServiceImpl::SubmitSubtasks(grpc::ServerContext*,
    const gpu::lb::v1::SubmitSubtasksRequest* req, gpu::lb::v1::SubmitSubtasksResponse* res) {
    auto rejected = queue_.enqueue(req->subtasks());
    res->set_accepted_count(req->subtasks_size() - static_cast<int>(rejected.size()));
    for (const auto& id : rejected) res->add_rejected_task_ids(id);
    res->set_message("subtasks queued");
    return grpc::Status::OK;
}

void SupermasterServiceImpl::dispatchLoop() {
    using Clock = std::chrono::steady_clock;
    constexpr size_t batchLimit = 8;
    constexpr size_t maxRetryBufferSize = 256;
    constexpr uint32_t maxTotalRetries = 10;
    constexpr int maxAttemptsPerWorker = 3;
    const size_t maxConcurrentDispatches = [] {
        const char* value = std::getenv("GPU_LB_MAX_CONCURRENT_DISPATCHES");
        if (!value) return size_t{8};
        try { return std::clamp<size_t>(std::stoul(value), 1, 64); }
        catch (...) { return size_t{8}; }
    }();
    struct PreparedTask {
        gpu::lb::v1::Subtask task;
        uint64_t memory = 0;
        uint32_t cpu_cores = 0;
        uint64_t ram_bytes = 0;
        std::string assignment_id;
        std::string gpu_client_id;
        std::string gpu_device_id;
    };
    struct DispatchBatch {
        std::string master_id;
        std::string endpoint;
        std::string batch_id;
        gpu::lb::v1::AssignTasksRequest request;
        std::vector<PreparedTask> tasks;
        uint32_t retry_count = 0;
        bool persisted_retry = false;
    };
    struct Metrics {
        std::atomic<uint64_t> dispatch_started{0}, dispatch_succeeded{0}, dispatch_failed{0};
        std::atomic<uint64_t> rpc_attempts{0}, retries_scheduled{0}, retries_exhausted{0};
        std::atomic<uint64_t> retry_overflows{0}, reconciliation_started{0}, reconciliation_succeeded{0};
        std::atomic<uint64_t> reconciliation_failed{0}, latency_total_ms{0}, latency_max_ms{0};
    } metrics;
    DispatchWorkerPool workers(maxConcurrentDispatches);
    const size_t maxConcurrentAllocations = [] {
        const char* value = std::getenv("GPU_LB_MAX_CONCURRENT_ALLOCATIONS");
        if (!value) return size_t{8};
        try { return std::clamp<size_t>(std::stoul(value), 1, 64); }
        catch (...) { return size_t{8}; }
    }();
    DispatchWorkerPool allocationWorkers(maxConcurrentAllocations);
    std::mutex reconciliationMutex;
    std::unordered_set<std::string> reconciling;

    auto serializeRetry = [&](const DispatchBatch& batch) {
        DispatchRetryRecord record;
        record.batch_id = batch.batch_id;
        record.master_id = batch.master_id;
        record.endpoint = batch.endpoint;
        record.retry_count = batch.retry_count;
        batch.request.SerializeToString(&record.payload);
        record.next_retry_ms = nowMs() + std::min<uint64_t>(30000, 500ULL << std::min<uint32_t>(batch.retry_count, 5));
        return record;
    };

    auto restoreBatch = [](const DispatchRetryRecord& record) -> std::optional<DispatchBatch> {
        DispatchBatch batch;
        batch.batch_id = record.batch_id;
        batch.master_id = record.master_id;
        batch.endpoint = record.endpoint;
        batch.retry_count = record.retry_count;
        batch.persisted_retry = true;
        if (!batch.request.ParseFromString(record.payload)) return std::nullopt;
        for (const auto& task : batch.request.subtasks()) {
            PreparedTask item;
            item.task = task;
            item.assignment_id = task.assignment_id();
            item.gpu_client_id = task.assigned_gpu_client_id();
            item.gpu_device_id = task.assigned_gpu_device_id();
            if (task.has_requirements()) {
                item.memory = task.requirements().minimum_gpu_memory_bytes();
                item.cpu_cores = task.requirements().minimum_cpu_cores();
                item.ram_bytes = task.requirements().minimum_ram_bytes();
            }
            batch.tasks.push_back(std::move(item));
        }
        return batch;
    };

    auto persistFailure = [&](DispatchBatch& batch, const std::string& reason) {
        ++batch.retry_count;
        auto record = serializeRetry(batch);
        if (batch.retry_count >= maxTotalRetries) {
            store_.deadLetterDispatchRetryRecord(record, reason);
            metrics.retries_exhausted++;
            metrics.dispatch_failed++;
            return;
        }
        const bool saved = store_.enqueueDispatchRetry(record, maxRetryBufferSize);
        if (saved) {
            metrics.retries_scheduled++;
        } else {
            metrics.retry_overflows++;
            metrics.retries_exhausted++;
            metrics.dispatch_failed++;
            std::cerr << "[Supermaster] retry queue overflow; batch " << batch.batch_id
                      << " moved to PostgreSQL dead letters; lease reconciliation retains safety\n";
        }
    };

    auto launchDispatch = [&](DispatchBatch batch) {
        return workers.submit([this, batch = std::move(batch), &metrics, &persistFailure]
            (const std::shared_ptr<DispatchCancellation>& cancellation) mutable {
            const auto startedAt = Clock::now();
            metrics.dispatch_started++;
            try {
                auto channel = grpc::CreateChannel(batch.endpoint, grpc::InsecureChannelCredentials());
                auto stub = gpu::lb::v1::MasterService::NewStub(channel);
                gpu::lb::v1::AssignTasksResponse response;
                grpc::Status status;
                for (int attempt = 0; attempt < maxAttemptsPerWorker && !cancellation->cancelled(); ++attempt) {
                    grpc::ClientContext context;
                    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
                    cancellation->setCancelCallback([&context] { context.TryCancel(); });
                    response.Clear();
                    metrics.rpc_attempts++;
                    status = stub->AssignTasks(&context, batch.request, &response);
                    cancellation->clearCancelCallback();
                    if (status.ok()) break;
                    if (attempt + 1 < maxAttemptsPerWorker) {
                        for (int wait = 0; wait < 25 && !cancellation->cancelled(); ++wait)
                            std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    }
                }
                if (cancellation->cancelled()) return;
                if (!status.ok()) {
                    persistFailure(batch, "assignment RPC retries exhausted: " + status.error_message());
                    return;
                }
                if (batch.persisted_retry) store_.deleteDispatchRetry(batch.batch_id);
                std::unordered_set<std::string> accepted;
                for (const auto& id : response.accepted_task_ids()) accepted.insert(id);
                for (const auto& item : batch.tasks) {
                    if (accepted.contains(item.task.task_id())) {
                        store_.markTaskAccepted(item.task.task_id(), batch.master_id);
                        continue;
                    }
                    const bool rolledBack = store_.requeueTask(item.task.task_id(), batch.master_id, item.memory);
                    if (rolledBack) {
                        registry_.release(batch.master_id, 1, item.memory, item.cpu_cores,
                                          item.ram_bytes, item.gpu_client_id, item.gpu_device_id);
                        auto retry = item.task;
                        retry.clear_assigned_gpu_client_id();
                        retry.clear_assigned_gpu_device_id();
                        retry.clear_assignment_id();
                        queue_.requeue(retry);
                    }
                }
                metrics.dispatch_succeeded++;
                const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - startedAt).count();
                metrics.latency_total_ms += static_cast<uint64_t>(elapsed);
                auto maximum = metrics.latency_max_ms.load();
                while (static_cast<uint64_t>(elapsed) > maximum &&
                       !metrics.latency_max_ms.compare_exchange_weak(maximum, static_cast<uint64_t>(elapsed))) {}
            } catch (const std::exception& error) {
                if (!cancellation->cancelled()) persistFailure(batch, error.what());
            }
        });
    };

    auto launchReconciliation = [&](RecoveredAssignment candidate) {
        const auto key = candidate.assignment_id;
        {
            std::lock_guard lock(reconciliationMutex);
            if (!reconciling.insert(key).second) return false;
        }
        const bool submitted = workers.submit([this, candidate = std::move(candidate), key,
                                                &reconciling, &reconciliationMutex, &metrics]
            (const std::shared_ptr<DispatchCancellation>& cancellation) mutable {
            struct Guard {
                std::unordered_set<std::string>& set;
                std::mutex& mutex;
                std::string key;
                ~Guard() { std::lock_guard lock(mutex); set.erase(key); }
            } guard{reconciling, reconciliationMutex, key};
            metrics.reconciliation_started++;
            if (cancellation->cancelled()) return;
            auto channel = grpc::CreateChannel(candidate.master_endpoint, grpc::InsecureChannelCredentials());
            auto stub = gpu::lb::v1::MasterService::NewStub(channel);
            gpu::lb::v1::GetAssignmentStatusRequest request;
            request.set_master_id(candidate.master_id);
            request.set_task_id(candidate.task.task_id());
            request.set_assignment_id(candidate.assignment_id);
            gpu::lb::v1::GetAssignmentStatusResponse response;
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
            cancellation->setCancelCallback([&context] { context.TryCancel(); });
            auto status = stub->GetAssignmentStatus(&context, request, &response);
            cancellation->clearCancelCallback();
            if (cancellation->cancelled()) return;
            if (!status.ok()) {
                metrics.reconciliation_failed++;
                return;
            }
            std::optional<RecoveredAssignment> recovered;
            if (!response.found()) {
                recovered = store_.requeueExpiredAssignment(candidate);
            } else if (response.status() == gpu::lb::v1::TASK_STATUS_REJECTED) {
                gpu::lb::v1::ReportTaskRejectionRequest rejection;
                rejection.set_master_id(candidate.master_id);
                rejection.set_task_id(candidate.task.task_id());
                rejection.set_assignment_id(candidate.assignment_id);
                rejection.set_reason("Master confirmed the assignment was rejected or expired");
                recovered = store_.rejectTask(rejection);
                if (recovered && !recovered->changed) recovered.reset();
            } else if (response.status() == gpu::lb::v1::TASK_STATUS_RUNNING ||
                       response.status() == gpu::lb::v1::TASK_STATUS_COMPLETED ||
                       response.status() == gpu::lb::v1::TASK_STATUS_FAILED) {
                store_.markTaskAccepted(candidate.task.task_id(), candidate.master_id);
            }
            if (recovered) {
                const auto& reservation = recovered->reservation;
                registry_.release(recovered->master_id, reservation.slots,
                                  reservation.gpu_memory_bytes, reservation.cpu_cores,
                                  reservation.ram_bytes, reservation.gpu_client_id,
                                  reservation.gpu_device_id);
                recovered->task.clear_assigned_gpu_client_id();
                recovered->task.clear_assigned_gpu_device_id();
                recovered->task.clear_assignment_id();
                queue_.requeue(recovered->task);
            }
            metrics.reconciliation_succeeded++;
        });
        if (!submitted) {
            std::lock_guard lock(reconciliationMutex);
            reconciling.erase(key);
        }
        return submitted;
    };

    auto launchAllocation = [&](gpu::lb::v1::Subtask first) {
        return allocationWorkers.submit([&, first]
            (const std::shared_ptr<DispatchCancellation>& cancellation) mutable {
            if (cancellation->cancelled()) {
                queue_.requeue(first);
                return;
            }
            auto selected = selector_.select(first);
            if (!selected) {
                queue_.requeue(first);
                return;
            }
            const std::string masterId = selected->info.master_id();
            const std::string batchId = "batch-" + std::to_string(nowMs()) + "-" + first.task_id();
            DispatchBatch batch;
            batch.master_id = masterId;
            batch.endpoint = selected->info.endpoint();
            batch.batch_id = batchId;
            batch.request.set_assignment_id(batchId);
            batch.request.set_master_id(masterId);
            batch.request.set_lease_expiry_ms(nowMs() + 30000);
            auto prepare = [&](const gpu::lb::v1::Subtask& task) {
                if (cancellation->cancelled()) return false;
                auto placedTask = task;
                auto candidate = selector_.select(placedTask);
                if (!candidate || candidate->info.master_id() != masterId) return false;
                const uint64_t memory = placedTask.has_requirements() ? placedTask.requirements().minimum_gpu_memory_bytes() : 0;
                const uint32_t cpuCores = placedTask.has_requirements() ? placedTask.requirements().minimum_cpu_cores() : 0;
                const uint64_t ramBytes = placedTask.has_requirements() ? placedTask.requirements().minimum_ram_bytes() : 0;
                const auto& requirements = placedTask.requirements();
                std::string gpuClientId, gpuDeviceId;
                for (const auto& gpu : candidate->info.gpus()) {
                    const auto key = gpu.client_id() + "\n" + gpu.device_id();
                    auto reserved = candidate->gpu_reservations.find(key);
                    auto used = reserved == candidate->gpu_reservations.end() ? ResourceReservation{} : reserved->second;
                    if (!gpu.free_memory_bytes() || used.slots >= 1 || used.gpu_memory_bytes > gpu.free_memory_bytes() ||
                        memory > gpu.free_memory_bytes() - used.gpu_memory_bytes) continue;
                    if (gpu.compute_capability_major() < requirements.minimum_compute_capability_major()) continue;
                    if (gpu.compute_capability_major() == requirements.minimum_compute_capability_major() &&
                        gpu.compute_capability_minor() < requirements.minimum_compute_capability_minor()) continue;
                    bool backendMatch = requirements.supported_backends_size() == 0;
                    for (auto backend : requirements.supported_backends()) if (backend == gpu.backend()) backendMatch = true;
                    if (!backendMatch) continue;
                    gpuClientId = gpu.client_id(); gpuDeviceId = gpu.device_id(); break;
                }
                if (gpuDeviceId.empty()) return false;
                placedTask.set_assigned_gpu_client_id(gpuClientId);
                placedTask.set_assigned_gpu_device_id(gpuDeviceId);
                if (!registry_.reserve(masterId, 1, memory, cpuCores, ramBytes, gpuClientId, gpuDeviceId)) return false;
                const std::string assignmentId = batchId + "-" + task.task_id();
                placedTask.set_assignment_id(assignmentId);
                if (!store_.assignTask(placedTask, masterId, assignmentId, nowMs() + 30000,
                                       memory, cpuCores, ramBytes, gpuClientId, gpuDeviceId)) {
                    registry_.release(masterId, 1, memory, cpuCores, ramBytes, gpuClientId, gpuDeviceId);
                    return false;
                }
                batch.tasks.push_back({placedTask, memory, cpuCores, ramBytes, assignmentId, gpuClientId, gpuDeviceId});
                *batch.request.add_subtasks() = placedTask;
                return true;
            };
            if (!prepare(first)) {
                queue_.requeue(first);
                return;
            }
            const size_t attempts = std::min(batchLimit - 1, queue_.size());
            for (size_t i = 0; i < attempts && !cancellation->cancelled(); ++i) {
                gpu::lb::v1::Subtask next;
                if (!queue_.pop(next)) break;
                if (!prepare(next)) queue_.requeue(next);
            }
            if (cancellation->cancelled()) {
                for (const auto& item : batch.tasks) {
                    if (store_.requeueTask(item.task.task_id(), masterId, item.memory)) {
                        registry_.release(masterId, 1, item.memory, item.cpu_cores,
                                          item.ram_bytes, item.gpu_client_id, item.gpu_device_id);
                        auto task = item.task;
                        task.clear_assigned_gpu_client_id();
                        task.clear_assigned_gpu_device_id();
                        task.clear_assignment_id();
                        queue_.requeue(task);
                    }
                }
                return;
            }
            if (!launchDispatch(std::move(batch)))
                std::cerr << "[Supermaster] dispatch capacity unavailable; prepared assignments remain lease-reconciled\n";
        });
    };

    auto lastReconciliation = Clock::now();
    auto lastMetrics = Clock::now();
    uint64_t previousSucceeded = 0;
    uint64_t previousStarted = 0;
    while (running_) {
        if (Clock::now() - lastReconciliation >= std::chrono::seconds(1) &&
            workers.active() < maxConcurrentDispatches) {
            for (auto& candidate : store_.loadExpiredAssignments(nowMs())) {
                if (workers.active() >= maxConcurrentDispatches) break;
                launchReconciliation(std::move(candidate));
            }
            lastReconciliation = Clock::now();
        }

        if (workers.active() < maxConcurrentDispatches) {
            auto due = store_.loadDueDispatchRetries(nowMs(), maxConcurrentDispatches - workers.active());
            for (const auto& record : due) {
                if (workers.active() >= maxConcurrentDispatches) break;
                auto retry = restoreBatch(record);
                if (!retry) {
                    store_.deadLetterDispatchRetry(record.batch_id, "persisted dispatch request could not be decoded");
                    metrics.retries_exhausted++;
                    continue;
                }
                if (retry->retry_count >= maxTotalRetries) {
                    store_.deadLetterDispatchRetry(record.batch_id, "maximum total retry count reached");
                    metrics.retries_exhausted++;
                    continue;
                }
                launchDispatch(std::move(*retry));
            }
        }

        while (allocationWorkers.active() < maxConcurrentAllocations &&
               workers.active() + allocationWorkers.active() < maxConcurrentDispatches) {
            gpu::lb::v1::Subtask first;
            if (!queue_.pop(first)) break;
            if (!launchAllocation(first)) {
                queue_.requeue(first);
                break;
            }
        }

        if (Clock::now() - lastMetrics >= std::chrono::seconds(10)) {
            const auto started = metrics.dispatch_started.load();
            const auto completed = metrics.dispatch_succeeded.load();
            const auto avgLatency = completed ? metrics.latency_total_ms.load() / completed : 0;
            const auto successRate = completed - previousSucceeded;
            const auto startRate = started - previousStarted;
            std::cout << "[DispatchMetrics] started_per_10s=" << startRate
                      << " succeeded_per_10s=" << successRate
                      << " pending_tasks=" << queue_.size()
                      << " persistent_retry_depth=" << store_.dispatchRetryQueueSize()
                      << " active_allocations=" << allocationWorkers.active()
                      << " allocation_limit=" << maxConcurrentAllocations
                      << " active_dispatches=" << workers.active()
                      << " dispatch_limit=" << maxConcurrentDispatches
                      << " started=" << started << " succeeded=" << completed
                      << " failed=" << metrics.dispatch_failed.load()
                      << " rpc_attempts=" << metrics.rpc_attempts.load()
                      << " retries_scheduled=" << metrics.retries_scheduled.load()
                      << " retries_exhausted=" << metrics.retries_exhausted.load()
                      << " retry_overflows=" << metrics.retry_overflows.load()
                      << " reconcile_started=" << metrics.reconciliation_started.load()
                      << " reconcile_ok=" << metrics.reconciliation_succeeded.load()
                      << " reconcile_failed=" << metrics.reconciliation_failed.load()
                      << " avg_latency_ms=" << avgLatency
                      << " max_latency_ms=" << metrics.latency_max_ms.load() << '\n';
            previousSucceeded = completed;
            previousStarted = started;
            lastMetrics = Clock::now();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    allocationWorkers.shutdown();
    workers.shutdown();
}
