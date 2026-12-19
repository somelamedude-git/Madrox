#include "supermaster/storage/postgres_store.hpp"
#include "supermaster/master_registry.hpp"
#include <cstdlib>
#include <chrono>
#include <algorithm>
#include <exception>
#include <iostream>
#include <string>

namespace {
constexpr uint64_t GiB = 1024ULL * 1024 * 1024;
}

int main() {
    const char* connection = std::getenv("GPU_LB_TEST_DATABASE_URL");
    if (!connection || !*connection) return 77;

    try {
        PostgresStore store(connection);
        store.initialize();

        const std::string suffix = std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());
        const std::string masterId = "reservation-test-master-" + suffix;
        const std::string taskId = "reservation-test-task-" + suffix;

        gpu::lb::v1::MasterInfo master;
        master.set_master_id(masterId);
        master.set_endpoint("127.0.0.1:0");
        master.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
        master.set_total_slots(2);
        master.set_available_slots(2);
        master.set_total_gpu_memory_bytes(16 * GiB);
        master.set_available_gpu_memory_bytes(16 * GiB);
        master.set_total_cpu_cores(8);
        master.set_available_cpu_cores(8);
        master.set_total_ram_bytes(16 * GiB);
        master.set_available_ram_bytes(16 * GiB);
        auto* device = master.add_gpus();
        device->set_client_id("client-1");
        device->set_device_id("gpu-0");
        device->set_free_memory_bytes(8 * GiB);
        device->set_total_memory_bytes(8 * GiB);
        device->set_backend(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
        device->set_compute_capability_major(8);
        device->set_compute_capability_minor(6);
        auto* secondDevice = master.add_gpus();
        secondDevice->set_client_id("client-1");
        secondDevice->set_device_id("gpu-1");
        secondDevice->set_free_memory_bytes(8 * GiB);
        secondDevice->set_total_memory_bytes(8 * GiB);
        secondDevice->set_backend(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
        secondDevice->set_compute_capability_major(8);
        secondDevice->set_compute_capability_minor(6);
        const std::string lease = "test-lease-" + suffix;
        MasterRegistry registry(store);
        std::string message;
        if (!registry.registerMaster(master, lease, message)) return 1;
        gpu::lb::v1::ResourceReportRequest report;
        report.set_master_id(masterId);
        report.set_lease_id(lease);
        report.set_sequence_number(1);
        report.set_total_slots(2);
        report.set_available_slots(2);
        report.set_total_gpu_memory_bytes(16 * GiB);
        report.set_available_gpu_memory_bytes(16 * GiB);
        report.set_total_cpu_cores(8);
        report.set_available_cpu_cores(8);
        report.set_total_ram_bytes(16 * GiB);
        report.set_available_ram_bytes(16 * GiB);
        *report.add_gpus() = *device;
        *report.add_gpus() = *secondDevice;
        if (!registry.updateResources(report, lease)) return 24;

        gpu::lb::v1::Subtask task;
        task.set_task_id(taskId);
        task.mutable_requirements()->set_minimum_gpu_memory_bytes(1 * GiB);
        task.mutable_requirements()->set_minimum_cpu_cores(2);
        task.mutable_requirements()->set_minimum_ram_bytes(3 * GiB);
        google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask> tasks;
        *tasks.Add() = task;
        if (!store.enqueueTasks(tasks).empty()) return 2;
        if (!registry.reserve(masterId, 1, 1 * GiB, 2, 3 * GiB, "client-1", "gpu-0")) return 3;
        if (registry.reserve(masterId, 2, 0, 0, 0, "client-1", "gpu-0")) return 4;
        if (registry.reserve(masterId, 1, 0, 7, 0, "client-1", "gpu-0")) return 5;
        if (!store.assignTask(task, masterId, "assignment-" + suffix, 9999999999999ULL,
                              1 * GiB, 2, 3 * GiB, "client-1", "gpu-0")) return 6;

        auto reserved = store.masterReservations(masterId);
        if (reserved.slots != 1 || reserved.gpu_memory_bytes != 1 * GiB ||
            reserved.cpu_cores != 2 || reserved.ram_bytes != 3 * GiB) return 7;
        auto gpuReservations = store.gpuReservations(masterId);
        auto gpuReservation = gpuReservations.find("client-1\ngpu-0");
        if (gpuReservation == gpuReservations.end() || gpuReservation->second.slots != 1 ||
            gpuReservation->second.gpu_memory_bytes != 1 * GiB) return 44;
        gpu::lb::v1::Subtask overcommitTask;
        overcommitTask.set_task_id(taskId + "-overcommit");
        google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask> overcommitTasks;
        *overcommitTasks.Add() = overcommitTask;
        if (!store.enqueueTasks(overcommitTasks).empty()) return 8;
        if (store.assignTask(overcommitTask, masterId, "assignment-overcommit-" + suffix,
                             9999999999999ULL, 0, 7, 0, "client-1", "gpu-0")) return 9;
        gpu::lb::v1::Subtask sameGpuTask;
        sameGpuTask.set_task_id(taskId + "-same-gpu");
        google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask> sameGpuTasks;
        *sameGpuTasks.Add() = sameGpuTask;
        if (!store.enqueueTasks(sameGpuTasks).empty()) return 36;
        if (store.assignTask(sameGpuTask, masterId, "assignment-same-gpu-" + suffix,
                             9999999999999ULL, 0, 0, 0, "client-1", "gpu-0")) return 37;
        reserved = store.masterReservations(masterId);
        if (reserved.slots != 1 || reserved.gpu_memory_bytes != 1 * GiB ||
            reserved.cpu_cores != 2 || reserved.ram_bytes != 3 * GiB) return 10;
        auto registryRecord = registry.get(masterId);
        if (!registryRecord || registryRecord->reserved_slots != 1 ||
            registryRecord->reserved_memory_bytes != 1 * GiB ||
            registryRecord->reserved_cpu_cores != 2 ||
            registryRecord->reserved_ram_bytes != 3 * GiB) return 11;

        if (!store.markTaskAccepted(taskId, masterId)) return 12;

        gpu::lb::v1::ReportTaskCompletionRequest completion;
        completion.set_master_id(masterId);
        completion.set_task_id(taskId);
        completion.set_status(gpu::lb::v1::TASK_STATUS_COMPLETED);
        auto first = store.completeTask(completion);
        if (!first || !first->released) return 13;
        registry.release(masterId, first->reservation.slots, first->reservation.gpu_memory_bytes,
                         first->reservation.cpu_cores, first->reservation.ram_bytes,
                         first->reservation.gpu_client_id, first->reservation.gpu_device_id);

        reserved = store.masterReservations(masterId);
        if (reserved.slots || reserved.gpu_memory_bytes || reserved.cpu_cores || reserved.ram_bytes) return 14;
        gpuReservations = store.gpuReservations(masterId);
        gpuReservation = gpuReservations.find("client-1\ngpu-0");
        if (gpuReservation == gpuReservations.end() || gpuReservation->second.slots ||
            gpuReservation->second.gpu_memory_bytes) return 45;
        registryRecord = registry.get(masterId);
        if (!registryRecord || registryRecord->reserved_slots || registryRecord->reserved_memory_bytes ||
            registryRecord->reserved_cpu_cores || registryRecord->reserved_ram_bytes) return 15;

        auto duplicate = store.completeTask(completion);
        if (!duplicate || duplicate->released) return 16;

        reserved = store.masterReservations(masterId);
        if (reserved.slots || reserved.gpu_memory_bytes || reserved.cpu_cores || reserved.ram_bytes) return 17;

        gpu::lb::v1::Subtask retryTask;
        const std::string retryTaskId = taskId + "-retry";
        retryTask.set_task_id(retryTaskId);
        google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask> retryTasks;
        *retryTasks.Add() = retryTask;
        if (!store.enqueueTasks(retryTasks).empty()) return 18;
        if (!registry.reserve(masterId, 1, 2 * GiB, 1, 2 * GiB, "client-1", "gpu-0")) return 19;
        if (!store.assignTask(retryTask, masterId, "assignment-retry-" + suffix,
                              9999999999999ULL, 2 * GiB, 1, 2 * GiB, "client-1", "gpu-0")) return 20;
        if (!store.requeueTask(retryTaskId, masterId, 2 * GiB)) return 21;
        registry.release(masterId, 1, 2 * GiB, 1, 2 * GiB, "client-1", "gpu-0");
        reserved = store.masterReservations(masterId);
        if (reserved.slots || reserved.gpu_memory_bytes || reserved.cpu_cores || reserved.ram_bytes) return 22;
        auto pending = store.loadPendingTasks();
        bool foundRetry = false;
        for (const auto& pendingTask : pending)
            if (pendingTask.task_id() == retryTaskId) foundRetry = true;
        if (!foundRetry) return 23;

        gpu::lb::v1::Subtask rejectTask;
        const std::string rejectTaskId = taskId + "-reject";
        rejectTask.set_task_id(rejectTaskId);
        google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask> rejectTasks;
        *rejectTasks.Add() = rejectTask;
        if (!store.enqueueTasks(rejectTasks).empty()) return 25;
        if (!registry.reserve(masterId, 1, 1 * GiB, 1, 1 * GiB, "client-1", "gpu-0")) return 26;
        if (!store.assignTask(rejectTask, masterId, "assignment-reject-" + suffix,
                              9999999999999ULL, 1 * GiB, 1, 1 * GiB, "client-1", "gpu-0")) return 27;
        if (!store.markTaskAccepted(rejectTaskId, masterId)) return 28;
        gpu::lb::v1::ReportTaskRejectionRequest rejection;
        rejection.set_master_id(masterId);
        rejection.set_task_id(rejectTaskId);
        rejection.set_assignment_id("assignment-reject-" + suffix);
        rejection.set_reason("device unavailable");
        auto rejected = store.rejectTask(rejection);
        if (!rejected || !rejected->changed || rejected->task.task_id() != rejectTaskId) return 29;
        registry.release(masterId, rejected->reservation.slots, rejected->reservation.gpu_memory_bytes,
                         rejected->reservation.cpu_cores, rejected->reservation.ram_bytes,
                         rejected->reservation.gpu_client_id, rejected->reservation.gpu_device_id);
        auto duplicateRejection = store.rejectTask(rejection);
        if (!duplicateRejection || duplicateRejection->changed) return 30;
        if (!registry.reserve(masterId, 1, 1 * GiB, 1, 1 * GiB, "client-1", "gpu-0")) return 38;
        if (!store.assignTask(rejectTask, masterId, "assignment-reject-retry-" + suffix,
                              9999999999999ULL, 1 * GiB, 1, 1 * GiB, "client-1", "gpu-0")) return 39;
        auto delayedDuplicate = store.rejectTask(rejection);
        if (!delayedDuplicate || delayedDuplicate->changed) return 40;
        reserved = store.masterReservations(masterId);
        if (reserved.slots != 1 || reserved.gpu_memory_bytes != 1 * GiB) return 41;
        gpu::lb::v1::ReportTaskCompletionRequest rejectionRetryCompletion;
        rejectionRetryCompletion.set_master_id(masterId);
        rejectionRetryCompletion.set_task_id(rejectTaskId);
        rejectionRetryCompletion.set_status(gpu::lb::v1::TASK_STATUS_COMPLETED);
        auto rejectionRetryReleased = store.completeTask(rejectionRetryCompletion);
        if (!rejectionRetryReleased || !rejectionRetryReleased->released) return 42;
        registry.release(masterId, rejectionRetryReleased->reservation.slots,
                         rejectionRetryReleased->reservation.gpu_memory_bytes,
                         rejectionRetryReleased->reservation.cpu_cores,
                         rejectionRetryReleased->reservation.ram_bytes,
                         rejectionRetryReleased->reservation.gpu_client_id,
                         rejectionRetryReleased->reservation.gpu_device_id);

        gpu::lb::v1::Subtask expiredTask;
        const std::string expiredTaskId = taskId + "-expired";
        expiredTask.set_task_id(expiredTaskId);
        google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask> expiredTasks;
        *expiredTasks.Add() = expiredTask;
        if (!store.enqueueTasks(expiredTasks).empty()) return 31;
        if (!registry.reserve(masterId, 1, 1 * GiB, 1, 1 * GiB, "client-1", "gpu-0")) return 32;
        if (!store.assignTask(expiredTask, masterId, "assignment-expired-" + suffix,
                              1, 1 * GiB, 1, 1 * GiB, "client-1", "gpu-0")) return 33;
        const auto now = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());
        auto candidates = store.loadExpiredAssignments(now);
        auto candidate = std::find_if(candidates.begin(), candidates.end(), [&](const auto& item) {
            return item.task.task_id() == expiredTaskId;
        });
        if (candidate == candidates.end()) return 34;
        auto reconciled = store.requeueExpiredAssignment(*candidate);
        if (!reconciled || reconciled->task.task_id() != expiredTaskId) return 43;
        registry.release(masterId, reconciled->reservation.slots,
                         reconciled->reservation.gpu_memory_bytes,
                         reconciled->reservation.cpu_cores,
                         reconciled->reservation.ram_bytes,
                         reconciled->reservation.gpu_client_id,
                         reconciled->reservation.gpu_device_id);
        auto remaining = store.loadExpiredAssignments(now);
        if (std::any_of(remaining.begin(), remaining.end(), [&](const auto& item) {
            return item.task.task_id() == expiredTaskId;
        })) return 35;
        DispatchRetryRecord retryRecord;
        retryRecord.batch_id = "dispatch-retry-" + suffix;
        retryRecord.master_id = masterId;
        retryRecord.endpoint = "127.0.0.1:7101";
        retryRecord.payload = std::string("protobuf\0payload", 15);
        retryRecord.retry_count = 2;
        retryRecord.next_retry_ms = 0;
        if (!store.enqueueDispatchRetry(retryRecord, 8)) return 46;
        if (store.dispatchRetryQueueSize() == 0) return 47;
        auto dueRetries = store.loadDueDispatchRetries(now, 8);
        auto persistedRetry = std::find_if(dueRetries.begin(), dueRetries.end(), [&](const auto& item) {
            return item.batch_id == retryRecord.batch_id;
        });
        if (persistedRetry == dueRetries.end() || persistedRetry->payload != retryRecord.payload ||
            persistedRetry->retry_count != retryRecord.retry_count) return 48;
        auto secondRead = store.loadDueDispatchRetries(now, 8);
        if (std::any_of(secondRead.begin(), secondRead.end(), [&](const auto& item) {
            return item.batch_id == retryRecord.batch_id;
        })) return 49;
        {
            PostgresStore reopenedStore(connection);
            auto afterRestart = reopenedStore.loadDueDispatchRetries(now + 30001, 8);
            auto durable = std::find_if(afterRestart.begin(), afterRestart.end(), [&](const auto& item) {
                return item.batch_id == retryRecord.batch_id && item.payload == retryRecord.payload;
            });
            if (durable == afterRestart.end()) return 54;
        }
        if (!store.deleteDispatchRetry(retryRecord.batch_id)) return 50;
        if (store.dispatchRetryQueueSize() != 0) return 51;
        DispatchRetryRecord deadRecord = retryRecord;
        deadRecord.batch_id += "-dead";
        if (!store.deadLetterDispatchRetryRecord(deadRecord, "retry limit reached")) return 52;
        DispatchRetryRecord overflowRecord = retryRecord;
        overflowRecord.batch_id += "-overflow";
        if (store.enqueueDispatchRetry(overflowRecord, 0)) return 53;
        std::cout << "PostgreSQL reservation and dispatch retry lifecycle passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 9;
    }
}
