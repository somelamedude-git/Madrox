#include "master/master_service.hpp"
#include <chrono>
#include <iostream>

namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
}

grpc::Status MasterServiceImpl::AssignTasks(grpc::ServerContext*,
    const gpu::lb::v1::AssignTasksRequest* request, gpu::lb::v1::AssignTasksResponse* response) {
    if (request->master_id().empty()) return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "master_id is required");
    if (request->master_id() != master_id_)
        return grpc::Status(grpc::StatusCode::PERMISSION_DENIED, "assignment targets a different Master");
    gpu::lb::v1::AssignTasksRequest eligible;
    eligible.set_assignment_id(request->assignment_id());
    eligible.set_master_id(request->master_id());
    eligible.set_lease_expiry_ms(request->lease_expiry_ms());
    for (const auto& task : request->subtasks()) {
        const std::string taskAssignmentId = task.assignment_id().empty()
            ? request->assignment_id() : task.assignment_id();
        if (tasks_.hasAssignment(task.task_id(), taskAssignmentId) ||
            clients_.hasAvailableClientFor(task)) {
            *eligible.add_subtasks() = task;
        } else {
            auto* rejected = response->add_rejected_tasks();
            rejected->set_task_id(task.task_id());
            rejected->set_reason("no currently available GPU client satisfies task requirements");
        }
    }
    std::vector<std::string> accepted;
    auto rejected = tasks_.enqueue(eligible, accepted);
    response->set_assignment_id(request->assignment_id());
    response->set_timestamp_ms(nowMs());
    for (const auto& id : accepted) response->add_accepted_task_ids(id);
    for (const auto& item : rejected) *response->add_rejected_tasks() = item;
    if (response->rejected_tasks_size() == 0) response->set_status(gpu::lb::v1::ASSIGNMENT_STATUS_ACCEPTED);
    else if (accepted.empty()) response->set_status(gpu::lb::v1::ASSIGNMENT_STATUS_REJECTED);
    else response->set_status(gpu::lb::v1::ASSIGNMENT_STATUS_PARTIAL);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::RegisterClient(grpc::ServerContext*,
    const gpu::lb::v1::RegisterClientRequest* request, gpu::lb::v1::RegisterClientResponse* response) {
    if (!request->has_client()) return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "client is required");
    const bool ok = clients_.registerClient(request->client());
    response->set_accepted(ok);
    response->set_client_id(request->client().client_id());
    response->set_heartbeat_interval_ms(5000);
    response->set_message(ok ? "registered" : "client_id and at least one GPU are required");
    if (ok) {
        std::cout << "[Master] registered GPU client " << request->client().client_id()
                  << " | GPUs=" << request->client().gpus_size()
                  << " | region=" << request->client().region() << '\n';
    } else {
        std::cerr << "[Master] rejected GPU client registration\n";
    }
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::ClientHeartbeat(grpc::ServerContext*,
    const gpu::lb::v1::ClientHeartbeatRequest* request, gpu::lb::v1::ClientHeartbeatResponse* response) {
    bool ok = clients_.heartbeat(*request);
    response->set_accepted(ok);
    response->set_message(ok ? "heartbeat accepted" : "unknown client or stale sequence number");
    if (ok) {
        std::cout << "[Master] heartbeat received from GPU client "
                  << request->client_id() << " | sequence="
                  << request->sequence_number() << '\n';
    } else {
        std::cerr << "[Master] rejected heartbeat from GPU client "
                  << request->client_id() << " | sequence="
                  << request->sequence_number() << '\n';
    }
    return grpc::Status::OK;
}

void MasterServiceImpl::reapExpiredTasks() {
    for (const auto& assignment : tasks_.expireUnacknowledged()) {
        gpu::lb::v1::ReportTaskRejectionRequest rejection;
        rejection.set_master_id(master_id_);
        rejection.set_task_id(assignment.task.task_id());
        rejection.set_assignment_id(assignment.assignment_id);
        rejection.set_reason("client did not acknowledge the task before its lease expired");
        if (report_rejection_) report_rejection_(rejection);
    }
}

grpc::Status MasterServiceImpl::PullTask(grpc::ServerContext*,
    const gpu::lb::v1::PullTaskRequest* request, gpu::lb::v1::PullTaskResponse* response) {
    reapExpiredTasks();
    auto client = clients_.get(request->client_id());
    if (!client || client->info.status() != gpu::lb::v1::NODE_STATUS_AVAILABLE) {
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "client is not registered and available");
    }
    auto assignment = tasks_.pull(client->info);
    if (!assignment) {
        response->set_task_available(false);
        return grpc::Status::OK;
    }
    response->set_task_available(true);
    *response->mutable_task() = assignment->task;
    response->set_assignment_id(assignment->assignment_id);
    response->set_lease_expiry_ms(assignment->lease_expiry_ms);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::AcknowledgeTask(grpc::ServerContext*,
    const gpu::lb::v1::AcknowledgeTaskRequest* request, gpu::lb::v1::AcknowledgeTaskResponse* response) {
    reapExpiredTasks();
    std::string message;
    bool ok = tasks_.acknowledge(request->client_id(), request->task_id(), request->accepted(),
                                 request->rejection_reason(), message);
    bool reported = true;
    if (ok && !request->accepted()) {
        gpu::lb::v1::ReportTaskRejectionRequest rejection;
        rejection.set_master_id(master_id_);
        rejection.set_task_id(request->task_id());
        rejection.set_reason(request->rejection_reason());
        auto assignment = tasks_.getAssignment(request->task_id());
        if (assignment) rejection.set_assignment_id(assignment->assignment_id);
        reported = report_rejection_ && report_rejection_(rejection);
        message = reported ? "rejection reported or durably queued for Supermaster"
                           : "rejection could not be persisted; Supermaster notification is pending";
    }
    response->set_accepted(ok && request->accepted());
    response->set_message(message);
    return grpc::Status::OK;
}

grpc::Status MasterServiceImpl::SubmitTaskResult(grpc::ServerContext*,
    const gpu::lb::v1::SubmitTaskResultRequest* request, gpu::lb::v1::SubmitTaskResultResponse* response) {
    std::string message;
    bool ok = tasks_.complete(request->client_id(), request->task_id(), request->status(), message);
    if (ok) {
        gpu::lb::v1::ReportTaskCompletionRequest completion;
        completion.set_master_id(master_id_);
        completion.set_task_id(request->task_id());
        completion.set_status(request->status());
        completion.set_result_uri(request->result_uri());
        completion.set_result_sha256(request->result_sha256());
        completion.set_execution_time_ms(request->execution_time_ms());
        ok = report_completion_ && report_completion_(completion);
        message = ok ? "result recorded; completion delivered or durably queued for resource release"
                     : "result recorded locally, but completion notification could not be persisted";
    }
    response->set_accepted(ok);
    response->set_message(message);
    return grpc::Status::OK;
}


grpc::Status MasterServiceImpl::GetAssignmentStatus(grpc::ServerContext*,
    const gpu::lb::v1::GetAssignmentStatusRequest* request,
    gpu::lb::v1::GetAssignmentStatusResponse* response) {
    if (request->master_id() != master_id_)
        return {grpc::StatusCode::PERMISSION_DENIED, "assignment status requested from the wrong Master"};
    reapExpiredTasks();
    auto assignment = tasks_.getAssignment(request->task_id());
    if (!assignment || assignment->assignment_id != request->assignment_id()) {
        response->set_found(false);
        response->set_message("assignment is not present on this Master");
        return grpc::Status::OK;
    }
    response->set_found(true);
    response->set_status(assignment->status);
    response->set_message("assignment status returned");
    return grpc::Status::OK;
}
