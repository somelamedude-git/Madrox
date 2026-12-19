#pragma once
#include "client_manager.hpp"
#include "task_queue.hpp"
#include "gpu_lb.grpc.pb.h"
#include <functional>
#include <utility>

class MasterServiceImpl final : public gpu::lb::v1::MasterService::Service {
public:
    MasterServiceImpl(ClientManager& clients, TaskQueue& tasks, std::string master_id,
                      std::function<bool(const gpu::lb::v1::ReportTaskCompletionRequest&)> report_completion,
                      std::function<bool(const gpu::lb::v1::ReportTaskRejectionRequest&)> report_rejection = {})
        : clients_(clients), tasks_(tasks), master_id_(std::move(master_id)),
          report_completion_(std::move(report_completion)), report_rejection_(std::move(report_rejection)) {}

    grpc::Status AssignTasks(grpc::ServerContext*, const gpu::lb::v1::AssignTasksRequest*,
                             gpu::lb::v1::AssignTasksResponse*) override;
    grpc::Status RegisterClient(grpc::ServerContext*, const gpu::lb::v1::RegisterClientRequest*,
                                gpu::lb::v1::RegisterClientResponse*) override;
    grpc::Status ClientHeartbeat(grpc::ServerContext*, const gpu::lb::v1::ClientHeartbeatRequest*,
                                 gpu::lb::v1::ClientHeartbeatResponse*) override;
    grpc::Status PullTask(grpc::ServerContext*, const gpu::lb::v1::PullTaskRequest*,
                          gpu::lb::v1::PullTaskResponse*) override;
    grpc::Status AcknowledgeTask(grpc::ServerContext*, const gpu::lb::v1::AcknowledgeTaskRequest*,
                                 gpu::lb::v1::AcknowledgeTaskResponse*) override;
    grpc::Status SubmitTaskResult(grpc::ServerContext*, const gpu::lb::v1::SubmitTaskResultRequest*,
                                  gpu::lb::v1::SubmitTaskResultResponse*) override;
    grpc::Status GetAssignmentStatus(grpc::ServerContext*, const gpu::lb::v1::GetAssignmentStatusRequest*,
                                     gpu::lb::v1::GetAssignmentStatusResponse*) override;
    void reapExpiredTasks();

private:
    ClientManager& clients_;
    TaskQueue& tasks_;
    std::string master_id_;
    std::function<bool(const gpu::lb::v1::ReportTaskCompletionRequest&)> report_completion_;
    std::function<bool(const gpu::lb::v1::ReportTaskRejectionRequest&)> report_rejection_;
};
