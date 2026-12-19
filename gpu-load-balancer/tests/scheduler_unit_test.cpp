#include "master/task_queue.hpp"
#include "master/durable_outbox.hpp"
#include <filesystem>
#include "master/client_manager.hpp"
#include "master/master_service.hpp"
#include "master/resource_manager.hpp"
#include "supermaster/master_selector.hpp"
#include <cassert>
#include <cstdint>
#include <string>
#include <vector>

namespace {
constexpr uint64_t GiB = 1024ULL * 1024 * 1024;

gpu::lb::v1::ClientInfo makeClient() {
    gpu::lb::v1::ClientInfo client;
    client.set_client_id("client-1");
    client.set_cpu_cores(8);
    client.set_available_cpu_cores(8);
    client.set_total_ram_bytes(16 * GiB);
    client.set_available_ram_bytes(12 * GiB);
    client.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    auto* gpu = client.add_gpus();
    gpu->set_device_id("gpu-0");
    gpu->set_free_memory_bytes(8 * GiB);
    gpu->set_total_memory_bytes(10 * GiB);
    gpu->set_compute_capability_major(8);
    gpu->set_compute_capability_minor(6);
    gpu->set_backend(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
    return client;
}

gpu::lb::v1::Subtask makeTask(const std::string& id) {
    gpu::lb::v1::Subtask task;
    task.set_task_id(id);
    auto* req = task.mutable_requirements();
    req->set_minimum_gpu_memory_bytes(2 * GiB);
    req->set_minimum_compute_capability_major(8);
    req->set_minimum_compute_capability_minor(0);
    req->add_supported_backends(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
    req->set_minimum_cpu_cores(2);
    req->set_minimum_ram_bytes(2 * GiB);
    return task;
}

MasterRecord makeMaster(const std::string& id, double utilization) {
    MasterRecord record;
    record.info.set_master_id(id);
    record.info.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    record.info.set_available_slots(4);
    record.info.set_available_gpu_memory_bytes(8 * GiB);
    record.info.set_average_gpu_utilization(utilization);
    record.info.set_available_cpu_cores(8);
    record.info.set_available_ram_bytes(8 * GiB);
    auto* gpu = record.info.add_gpus();
    gpu->set_client_id("client-1");
    gpu->set_device_id("gpu-0");
    gpu->set_free_memory_bytes(8 * GiB);
    gpu->set_compute_capability_major(8);
    gpu->set_compute_capability_minor(6);
    gpu->set_backend(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
    return record;
}

void testTaskQueueLifecycle() {
    TaskQueue queue;
    gpu::lb::v1::AssignTasksRequest request;
    request.set_assignment_id("assignment-1");
    request.set_master_id("master-1");
    request.set_lease_expiry_ms(9999999999999ULL);
    *request.add_subtasks() = makeTask("task-1");
    std::vector<std::string> accepted;
    auto rejected = queue.enqueue(request, accepted);
    assert(rejected.empty());
    assert(accepted.size() == 1);
    assert(queue.pendingCount() == 1);
    assert(queue.hasAssignment("task-1", "assignment-1"));
    accepted.clear();
    assert(queue.enqueue(request, accepted).empty());
    assert(accepted.size() == 1);
    assert(queue.pendingCount() == 1);
    request.set_assignment_id("different-assignment");
    accepted.clear();
    rejected = queue.enqueue(request, accepted);
    assert(rejected.size() == 1);
    assert(accepted.empty());
    request.set_assignment_id("assignment-1");

    auto client = makeClient();
    auto assignment = queue.pull(client);
    assert(assignment.has_value());
    assert(assignment->task.task_id() == "task-1");
    assert(!queue.pull(client).has_value());
    gpu::lb::v1::AssignTasksRequest secondRequest;
    secondRequest.set_assignment_id("assignment-2");
    secondRequest.set_master_id("master-1");
    *secondRequest.add_subtasks() = makeTask("task-2");
    accepted.clear();
    assert(queue.enqueue(secondRequest, accepted).empty());
    assert(accepted.size() == 1);
    assert(!queue.pull(client).has_value());

    std::string message;
    assert(queue.acknowledge("client-1", "task-1", false, "temporary rejection", message));
    assert(queue.pendingCount() == 1);
    assignment = queue.pull(client);
    assert(assignment.has_value());
    assert(assignment->task.task_id() == "task-2");
    assert(queue.acknowledge("client-1", "task-2", true, "", message));
    assert(queue.complete("client-1", "task-2", gpu::lb::v1::TASK_STATUS_COMPLETED, message));
    assert(!queue.pull(client).has_value());
    assert(!queue.acknowledge("client-1", "task-1", true, "", message));
    assert(!queue.complete("other-client", "task-2", gpu::lb::v1::TASK_STATUS_COMPLETED, message));
}




void testMasterRejectionReportsToSupermaster() {
    ClientManager clients;
    assert(clients.registerClient(makeClient()));
    TaskQueue queue;
    size_t reports = 0;
    MasterServiceImpl service(clients, queue, "master-1",
        [](const gpu::lb::v1::ReportTaskCompletionRequest&) { return true; },
        [&](const gpu::lb::v1::ReportTaskRejectionRequest& request) {
            assert(request.master_id() == "master-1");
            assert(request.task_id() == "rejected-task");
            assert(request.assignment_id() == "rejection-assignment");
            assert(request.reason() == "GPU became unavailable");
            ++reports;
            return true;
        });
    gpu::lb::v1::AssignTasksRequest assignment;
    assignment.set_master_id("master-1");
    assignment.set_assignment_id("rejection-assignment");
    *assignment.add_subtasks() = makeTask("rejected-task");
    gpu::lb::v1::AssignTasksResponse assigned;
    assert(service.AssignTasks(nullptr, &assignment, &assigned).ok());
    assert(assigned.accepted_task_ids_size() == 1);
    gpu::lb::v1::PullTaskRequest pull;
    pull.set_client_id("client-1");
    gpu::lb::v1::PullTaskResponse pulled;
    assert(service.PullTask(nullptr, &pull, &pulled).ok() && pulled.task_available());
    gpu::lb::v1::AcknowledgeTaskRequest ack;
    ack.set_client_id("client-1");
    ack.set_task_id("rejected-task");
    ack.set_accepted(false);
    ack.set_rejection_reason("GPU became unavailable");
    gpu::lb::v1::AcknowledgeTaskResponse response;
    assert(service.AcknowledgeTask(nullptr, &ack, &response).ok());
    assert(!response.accepted());
    assert(reports == 1);
    assert(queue.pendingCount() == 0);
    gpu::lb::v1::GetAssignmentStatusRequest statusRequest;
    statusRequest.set_master_id("master-1");
    statusRequest.set_task_id("rejected-task");
    statusRequest.set_assignment_id("rejection-assignment");
    gpu::lb::v1::GetAssignmentStatusResponse statusResponse;
    assert(service.GetAssignmentStatus(nullptr, &statusRequest, &statusResponse).ok());
    assert(statusResponse.found());
    assert(statusResponse.status() == gpu::lb::v1::TASK_STATUS_REJECTED);
    assert(service.PullTask(nullptr, &pull, &pulled).ok() && !pulled.task_available());
    assignment.set_assignment_id("rejection-retry-assignment");
    gpu::lb::v1::AssignTasksResponse reassigned;
    assert(service.AssignTasks(nullptr, &assignment, &reassigned).ok());
    assert(reassigned.accepted_task_ids_size() == 1);
    assert(service.GetAssignmentStatus(nullptr, &statusRequest, &statusResponse).ok());
    assert(!statusResponse.found());
    statusRequest.set_assignment_id("rejection-retry-assignment");
    assert(service.GetAssignmentStatus(nullptr, &statusRequest, &statusResponse).ok());
    assert(statusResponse.found());
}

void testDurableOutboxSurvivesRestart() {
    const auto path = (std::filesystem::temp_directory_path() / "gpu-lb-outbox-test.pb").string();
    std::filesystem::remove(path);
    gpu::lb::v1::PendingMasterEvent event;
    event.mutable_completion()->set_master_id("master-1");
    event.mutable_completion()->set_task_id("durable-task");
    event.mutable_completion()->set_status(gpu::lb::v1::TASK_STATUS_COMPLETED);
    gpu::lb::v1::PendingMasterEvent rejection;
    rejection.mutable_rejection()->set_master_id("master-1");
    rejection.mutable_rejection()->set_task_id("durable-rejection-task");
    rejection.mutable_rejection()->set_assignment_id("durable-rejection-assignment");
    rejection.mutable_rejection()->set_reason("GPU unavailable");
    {
        DurableOutbox outbox(path);
        assert(outbox.load());
        assert(outbox.push(event));
        assert(outbox.push(rejection));
        assert(outbox.snapshot().size() == 2);
    }
    {
        DurableOutbox recovered(path);
        assert(recovered.load());
        assert(recovered.snapshot().size() == 2);
        bool completionFound = false;
        bool rejectionFound = false;
        for (const auto& pending : recovered.snapshot()) {
            completionFound = completionFound || (pending.has_completion() &&
                pending.completion().task_id() == "durable-task");
            rejectionFound = rejectionFound || (pending.has_rejection() &&
                pending.rejection().task_id() == "durable-rejection-task");
        }
        assert(completionFound && rejectionFound);
        assert(recovered.acknowledge(event));
        assert(recovered.snapshot().size() == 1);
        assert(recovered.acknowledge(rejection));
        assert(recovered.snapshot().empty());
    }
    {
        DurableOutbox empty(path);
        assert(empty.load());
        assert(empty.snapshot().empty());
    }
    std::filesystem::remove(path);
}

void testPinnedGpuPlacement() {
    TaskQueue queue;
    gpu::lb::v1::AssignTasksRequest request;
    request.set_assignment_id("gpu-pinned-assignment");
    request.set_master_id("master-1");
    auto task = makeTask("gpu-pinned-task");
    task.set_assigned_gpu_client_id("client-1");
    task.set_assigned_gpu_device_id("gpu-1");
    *request.add_subtasks() = task;
    std::vector<std::string> accepted;
    assert(queue.enqueue(request, accepted).empty());
    auto client = makeClient();
    auto firstGpu = client.gpus(0);
    auto* secondGpu = client.add_gpus();
    *secondGpu = firstGpu;
    secondGpu->set_device_id("gpu-1");
    auto assignment = queue.pull(client);
    assert(assignment.has_value());
    assert(assignment->task.assigned_gpu_device_id() == "gpu-1");
}

void testBatchEnqueueIsIdempotent() {
    TaskQueue queue;
    gpu::lb::v1::AssignTasksRequest request;
    request.set_assignment_id("batch-assignment");
    request.set_master_id("master-1");
    std::vector<std::string> accepted;
    for (int i = 0; i < 8; ++i) {
        auto task = makeTask("batch-task-" + std::to_string(i));
        task.set_assignment_id("batch-assignment-" + task.task_id());
        *request.add_subtasks() = task;
    }
    assert(queue.enqueue(request, accepted).empty());
    assert(accepted.size() == 8);
    assert(queue.pendingCount() == 8);
    assert(queue.hasAssignment("batch-task-0", "batch-assignment-batch-task-0"));
    accepted.clear();
    assert(queue.enqueue(request, accepted).empty());
    assert(accepted.size() == 8);
    assert(queue.pendingCount() == 8);
}

void testMasterCompletionReportsToSupermaster() {
    ClientManager clients;
    assert(clients.registerClient(makeClient()));
    TaskQueue queue;
    size_t reports = 0;
    MasterServiceImpl service(clients, queue, "master-1",
        [&](const gpu::lb::v1::ReportTaskCompletionRequest& request) {
            assert(request.master_id() == "master-1");
            assert(request.task_id() == "completion-task");
            assert(request.status() == gpu::lb::v1::TASK_STATUS_COMPLETED);
            ++reports;
            return true;
        });

    gpu::lb::v1::AssignTasksRequest assignment;
    assignment.set_master_id("master-1");
    assignment.set_assignment_id("completion-assignment");
    *assignment.add_subtasks() = makeTask("completion-task");
    gpu::lb::v1::AssignTasksResponse assignmentResponse;
    assert(service.AssignTasks(nullptr, &assignment, &assignmentResponse).ok());
    assert(assignmentResponse.accepted_task_ids_size() == 1);

    gpu::lb::v1::PullTaskRequest pull;
    pull.set_client_id("client-1");
    gpu::lb::v1::PullTaskResponse pulled;
    assert(service.PullTask(nullptr, &pull, &pulled).ok());
    assert(pulled.task_available());

    gpu::lb::v1::AcknowledgeTaskRequest ack;
    ack.set_client_id("client-1");
    ack.set_task_id("completion-task");
    ack.set_accepted(true);
    gpu::lb::v1::AcknowledgeTaskResponse ackResponse;
    assert(service.AcknowledgeTask(nullptr, &ack, &ackResponse).ok());
    assert(ackResponse.accepted());

    gpu::lb::v1::SubmitTaskResultRequest result;
    result.set_client_id("client-1");
    result.set_task_id("completion-task");
    result.set_status(gpu::lb::v1::TASK_STATUS_COMPLETED);
    gpu::lb::v1::SubmitTaskResultResponse resultResponse;
    assert(service.SubmitTaskResult(nullptr, &result, &resultResponse).ok());
    assert(resultResponse.accepted());
    assert(reports == 1);

    assert(service.SubmitTaskResult(nullptr, &result, &resultResponse).ok());
    assert(resultResponse.accepted());
    assert(reports == 2);
}

void testExpiredAcknowledgementRequeues() {
    TaskQueue queue;
    gpu::lb::v1::AssignTasksRequest request;
    request.set_assignment_id("expired-assignment");
    request.set_master_id("master-1");
    request.set_lease_expiry_ms(1);
    *request.add_subtasks() = makeTask("expired-task");
    std::vector<std::string> accepted;
    assert(queue.enqueue(request, accepted).empty());
    auto client = makeClient();
    auto assignment = queue.pull(client);
    assert(assignment.has_value());
    auto expired = queue.expireUnacknowledged();
    assert(expired.size() == 1 && expired.front().task.task_id() == "expired-task");
    std::string message;
    assert(!queue.acknowledge("client-1", "expired-task", true, "", message));
    assert(queue.pendingCount() == 0);
}




void testExpiredClientAcknowledgementReportsToSupermaster() {
    ClientManager clients;
    assert(clients.registerClient(makeClient()));
    TaskQueue queue;
    size_t reports = 0;
    MasterServiceImpl service(clients, queue, "master-1",
        [](const gpu::lb::v1::ReportTaskCompletionRequest&) { return true; },
        [&](const gpu::lb::v1::ReportTaskRejectionRequest& request) {
            assert(request.task_id() == "expired-notify-task");
            assert(request.assignment_id() == "expired-notify-assignment");
            assert(request.reason().find("lease expired") != std::string::npos);
            ++reports;
            return true;
        });
    gpu::lb::v1::AssignTasksRequest assignment;
    assignment.set_master_id("master-1");
    assignment.set_assignment_id("expired-notify-assignment");
    assignment.set_lease_expiry_ms(1);
    *assignment.add_subtasks() = makeTask("expired-notify-task");
    gpu::lb::v1::AssignTasksResponse assigned;
    assert(service.AssignTasks(nullptr, &assignment, &assigned).ok());
    gpu::lb::v1::PullTaskRequest pull;
    pull.set_client_id("client-1");
    gpu::lb::v1::PullTaskResponse pulled;
    assert(service.PullTask(nullptr, &pull, &pulled).ok() && !pulled.task_available());
    service.reapExpiredTasks();
    assert(reports == 1);
    assert(queue.pendingCount() == 0);
    gpu::lb::v1::GetAssignmentStatusRequest expiredStatusRequest;
    expiredStatusRequest.set_master_id("master-1");
    expiredStatusRequest.set_task_id("expired-notify-task");
    expiredStatusRequest.set_assignment_id("expired-notify-assignment");
    gpu::lb::v1::GetAssignmentStatusResponse expiredStatusResponse;
    assert(service.GetAssignmentStatus(nullptr, &expiredStatusRequest, &expiredStatusResponse).ok());
    assert(expiredStatusResponse.found());
    assert(expiredStatusResponse.status() == gpu::lb::v1::TASK_STATUS_REJECTED);
    assignment.set_assignment_id("expired-retry-assignment");
    gpu::lb::v1::AssignTasksResponse retry;
    assignment.set_lease_expiry_ms(9999999999999ULL);
    assert(service.AssignTasks(nullptr, &assignment, &retry).ok());
    assert(retry.accepted_task_ids_size() == 1);
}

void testResourceAggregation() {
    ClientManager clients;
    auto availableClient = makeClient();
    auto busyClient = makeClient();
    busyClient.set_client_id("client-2");
    busyClient.set_status(gpu::lb::v1::NODE_STATUS_BUSY);
    assert(clients.registerClient(availableClient));
    assert(clients.registerClient(busyClient));

    ResourceManager resources(clients);
    auto report = resources.snapshot("master-1", "127.0.0.1:7101", "test-region");
    assert(report.connected_clients() == 2);
    assert(report.total_slots() == 2);
    assert(report.available_slots() == 1);
    assert(report.total_gpu_memory_bytes() == 20 * GiB);
    assert(report.available_gpu_memory_bytes() == 8 * GiB);
    assert(report.total_cpu_cores() == 16);
    assert(report.available_cpu_cores() == 8);
    assert(report.total_ram_bytes() == 32 * GiB);
    assert(report.available_ram_bytes() == 12 * GiB);
    size_t zeroFreeDevices = 0;
    for (const auto& gpu : report.gpus())
        if (gpu.free_memory_bytes() == 0) ++zeroFreeDevices;
    assert(zeroFreeDevices == 1);
}

void testClientResourceFiltering() {
    ClientManager clients;
    auto client = makeClient();
    assert(clients.registerClient(client));
    auto task = makeTask("client-filter-task");
    assert(clients.hasAvailableClientFor(task));

    auto cpuTask = task;
    cpuTask.mutable_requirements()->set_minimum_cpu_cores(9);
    assert(!clients.hasAvailableClientFor(cpuTask));

    auto ramTask = task;
    ramTask.mutable_requirements()->set_minimum_ram_bytes(13 * GiB);
    assert(!clients.hasAvailableClientFor(ramTask));

    auto backendTask = task;
    backendTask.mutable_requirements()->clear_supported_backends();
    backendTask.mutable_requirements()->add_supported_backends(gpu::lb::v1::COMPUTE_BACKEND_HIP);
    assert(!clients.hasAvailableClientFor(backendTask));

    gpu::lb::v1::ClientHeartbeatRequest heartbeat;
    heartbeat.set_client_id("client-1");
    heartbeat.set_sequence_number(1);
    heartbeat.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    heartbeat.set_available_cpu_cores(1);
    heartbeat.set_available_ram_bytes(1 * GiB);
    auto* gpu = heartbeat.add_gpus();
    gpu->set_free_memory_bytes(1 * GiB);
    gpu->set_compute_capability_major(8);
    gpu->set_compute_capability_minor(6);
    gpu->set_backend(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
    assert(clients.heartbeat(heartbeat));
    assert(!clients.hasAvailableClientFor(task));

    TaskQueue queue;
    MasterServiceImpl service(clients, queue, "master-1",
        [](const gpu::lb::v1::ReportTaskCompletionRequest&) { return true; });
    gpu::lb::v1::AssignTasksRequest assignment;
    assignment.set_master_id("master-1");
    assignment.set_assignment_id("master-assignment");
    *assignment.add_subtasks() = task;
    gpu::lb::v1::AssignTasksResponse response;
    auto status = service.AssignTasks(nullptr, &assignment, &response);
    assert(status.ok());
    assert(response.accepted_task_ids().empty());
    assert(response.rejected_tasks_size() == 1);
    assert(response.status() == gpu::lb::v1::ASSIGNMENT_STATUS_REJECTED);

    assignment.set_master_id("another-master");
    status = service.AssignTasks(nullptr, &assignment, &response);
    assert(status.error_code() == grpc::StatusCode::PERMISSION_DENIED);
}


void testPerGpuReservationsAffectSelection() {
    auto first = makeMaster("gpu-busy", 5.0);
    auto second = makeMaster("gpu-free", 40.0);
    ResourceReservation reservation;
    reservation.slots = 1;
    reservation.gpu_memory_bytes = 2 * GiB;
    first.gpu_reservations["client-1\ngpu-0"] = reservation;
    auto task = makeTask("per-gpu-selection");
    auto selected = MasterSelector::selectFrom({first, second}, task);
    assert(selected.has_value());
    assert(selected->info.master_id() == "gpu-free");
}

void testLeastLoadedAndResourceFilters() {
    std::vector<MasterRecord> masters{makeMaster("busy", 75.0), makeMaster("idle", 10.0)};
    auto task = makeTask("selection-task");
    auto selected = MasterSelector::selectFrom(masters, task);
    assert(selected.has_value());
    assert(selected->info.master_id() == "idle");

    auto unavailableMasters = masters;
    for (auto& master : unavailableMasters)
        master.info.set_status(gpu::lb::v1::NODE_STATUS_BUSY);
    assert(!MasterSelector::selectFrom(unavailableMasters, task).has_value());
    unavailableMasters = masters;
    for (auto& master : unavailableMasters)
        master.reserved_slots = master.info.available_slots();
    assert(!MasterSelector::selectFrom(unavailableMasters, task).has_value());

    auto impossibleGpu = task;
    impossibleGpu.mutable_requirements()->set_minimum_gpu_memory_bytes(9 * GiB);
    assert(!MasterSelector::selectFrom(masters, impossibleGpu).has_value());

    auto impossibleCpu = task;
    impossibleCpu.mutable_requirements()->set_minimum_cpu_cores(9);
    assert(!MasterSelector::selectFrom(masters, impossibleCpu).has_value());

    auto impossibleRam = task;
    impossibleRam.mutable_requirements()->set_minimum_ram_bytes(9 * GiB);
    assert(!MasterSelector::selectFrom(masters, impossibleRam).has_value());

    auto wrongBackend = task;
    wrongBackend.mutable_requirements()->clear_supported_backends();
    wrongBackend.mutable_requirements()->add_supported_backends(gpu::lb::v1::COMPUTE_BACKEND_HIP);
    assert(!MasterSelector::selectFrom(masters, wrongBackend).has_value());

    auto wrongCapability = task;
    wrongCapability.mutable_requirements()->set_minimum_compute_capability_major(9);
    assert(!MasterSelector::selectFrom(masters, wrongCapability).has_value());

    masters[1].reserved_cpu_cores = 7;
    selected = MasterSelector::selectFrom(masters, task);
    assert(selected.has_value());
    assert(selected->info.master_id() == "busy");

    masters[1].reserved_cpu_cores = 0;
    masters[1].reserved_ram_bytes = 7 * GiB;
    selected = MasterSelector::selectFrom(masters, task);
    assert(selected.has_value());
    assert(selected->info.master_id() == "busy");

    masters[1].reserved_ram_bytes = 0;
    masters[1].reserved_memory_bytes = 7 * GiB;
    selected = MasterSelector::selectFrom(masters, task);
    assert(selected.has_value());
    assert(selected->info.master_id() == "busy");
}
}

int main() {
    testTaskQueueLifecycle();
    testMasterRejectionReportsToSupermaster();
    testDurableOutboxSurvivesRestart();
    testPinnedGpuPlacement();
    testBatchEnqueueIsIdempotent();
    testMasterCompletionReportsToSupermaster();
    testExpiredAcknowledgementRequeues();
    testExpiredClientAcknowledgementReportsToSupermaster();
    testResourceAggregation();
    testClientResourceFiltering();
    testPerGpuReservationsAffectSelection();
    testLeastLoadedAndResourceFilters();
    return 0;
}
