#pragma once
#include "gpu_lb.grpc.pb.h"
#include "resource_manager.hpp"
#include "master/durable_outbox.hpp"
#include <atomic>
#include <string>
#include <thread>

class SupermasterReporter {
public:
    SupermasterReporter(std::string master_id, std::string endpoint, std::string region,
                        std::string supermaster_address, ResourceManager& resources);
    ~SupermasterReporter();
    bool start();
    void stop();
    bool reportCompletion(const gpu::lb::v1::ReportTaskCompletionRequest& request);
    bool reportRejection(const gpu::lb::v1::ReportTaskRejectionRequest& request);

private:
    void run();
    bool sendEvent(const gpu::lb::v1::PendingMasterEvent& event);
    void retryPendingEvents();
    std::string master_id_, endpoint_, region_, supermaster_address_, lease_id_;
    ResourceManager& resources_;
    std::unique_ptr<gpu::lb::v1::SupermasterService::Stub> stub_;
    std::atomic<bool> running_{false};
    std::thread thread_;
    uint64_t sequence_ = 0;
    uint64_t heartbeat_interval_ms_ = 5000;
    DurableOutbox outbox_;
};
