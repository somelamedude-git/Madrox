#pragma once

#include "gpu_lb.pb.h"
#include <libpq-fe.h>
#include <cstddef>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <unordered_map>

struct ResourceReservation {
    uint32_t slots = 0;
    uint64_t gpu_memory_bytes = 0;
    uint32_t cpu_cores = 0;
    uint64_t ram_bytes = 0;
    std::string gpu_client_id;
    std::string gpu_device_id;
};

struct CompletionOutcome {
    bool released = false;
    ResourceReservation reservation;
};

struct DispatchRetryRecord {
    std::string batch_id;
    std::string master_id;
    std::string endpoint;
    std::string payload;
    uint32_t retry_count = 0;
    uint64_t next_retry_ms = 0;
};

struct RecoveredAssignment {
    bool changed = true;
    std::string master_id;
    std::string assignment_id;
    std::string master_endpoint;
    gpu::lb::v1::Subtask task;
    ResourceReservation reservation;
};

class PostgresStore {
public:
    explicit PostgresStore(const std::string& connectionString);
    ~PostgresStore();

    PostgresStore(const PostgresStore&) = delete;
    PostgresStore& operator=(const PostgresStore&) = delete;

    void initialize();
    bool saveMaster(const gpu::lb::v1::MasterInfo& info, const std::string& lease);
    bool updateMasterResources(const gpu::lb::v1::ResourceReportRequest& report);
    bool updateHeartbeat(const std::string& id, const std::string& lease, uint64_t sequence);
    bool markMasterUnavailable(const std::string& id);
    ResourceReservation masterReservations(const std::string& id);
    std::unordered_map<std::string, ResourceReservation> gpuReservations(const std::string& id);
    std::vector<gpu::lb::v1::Subtask> loadPendingTasks();
    std::vector<std::string> enqueueTasks(const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>& tasks);
    bool assignTask(const gpu::lb::v1::Subtask& task, const std::string& masterId,
                    const std::string& assignmentId, uint64_t leaseExpiryMs, uint64_t memoryBytes,
                    uint32_t cpuCores, uint64_t ramBytes,
                    const std::string& gpuClientId, const std::string& gpuDeviceId);
    bool markTaskAccepted(const std::string& taskId, const std::string& masterId);
    bool requeueTask(const std::string& taskId, const std::string& masterId,
                     uint64_t memoryBytes);
    std::optional<CompletionOutcome> completeTask(const gpu::lb::v1::ReportTaskCompletionRequest& request);
    std::optional<RecoveredAssignment> rejectTask(const gpu::lb::v1::ReportTaskRejectionRequest& request);
    std::vector<RecoveredAssignment> loadExpiredAssignments(uint64_t nowMs);
    std::optional<RecoveredAssignment> requeueExpiredAssignment(const RecoveredAssignment& candidate);
    bool enqueueDispatchRetry(const DispatchRetryRecord& record, size_t maxPending);
    std::vector<DispatchRetryRecord> loadDueDispatchRetries(uint64_t nowMs, size_t limit);
    bool deleteDispatchRetry(const std::string& batchId);
    bool deadLetterDispatchRetry(const std::string& batchId, const std::string& reason);
    bool deadLetterDispatchRetryRecord(const DispatchRetryRecord& record, const std::string& reason);
    size_t dispatchRetryQueueSize();

private:
    PGconn* connection_ = nullptr;
    std::mutex mutex_;
};
