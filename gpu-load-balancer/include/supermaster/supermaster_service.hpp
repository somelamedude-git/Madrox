#pragma once
#include "supermaster/master_registry.hpp"
#include "supermaster/storage/postgres_store.hpp"
#include "supermaster/resource_tracker.hpp"
#include "supermaster/subtask_queue.hpp"
#include "supermaster/master_selector.hpp"
#include "supermaster/master_health_tracker.hpp"
#include "gpu_lb.grpc.pb.h"
#include <atomic>
#include <thread>
class SupermasterServiceImpl final : public gpu::lb::v1::SupermasterService::Service {
public:
    explicit SupermasterServiceImpl(PostgresStore& store);
    ~SupermasterServiceImpl();
    grpc::Status RegisterMaster(grpc::ServerContext*, const gpu::lb::v1::RegisterMasterRequest*, gpu::lb::v1::RegisterMasterResponse*) override;
    grpc::Status MasterHeartbeat(grpc::ServerContext*, const gpu::lb::v1::MasterHeartbeatRequest*, gpu::lb::v1::MasterHeartbeatResponse*) override;
    grpc::Status ReportResources(grpc::ServerContext*, const gpu::lb::v1::ResourceReportRequest*, gpu::lb::v1::ResourceReportResponse*) override;
    grpc::Status ReportTaskCompletion(grpc::ServerContext*, const gpu::lb::v1::ReportTaskCompletionRequest*, gpu::lb::v1::ReportTaskCompletionResponse*) override;
    grpc::Status ReportTaskRejection(grpc::ServerContext*, const gpu::lb::v1::ReportTaskRejectionRequest*, gpu::lb::v1::ReportTaskRejectionResponse*) override;
    grpc::Status SubmitSubtasks(grpc::ServerContext*, const gpu::lb::v1::SubmitSubtasksRequest*, gpu::lb::v1::SubmitSubtasksResponse*) override;
private:
    void dispatchLoop();
    PostgresStore& store_;
    MasterRegistry registry_;
    MasterHealthTracker health_;
    ResourceTracker resources_;
    SubtaskQueue queue_;
    MasterSelector selector_;
    std::atomic<bool> running_{true};
    std::thread dispatcher_;
};
