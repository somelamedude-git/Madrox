#include <grpcpp/grpcpp.h>
#include "master/supermaster_reporter.hpp"
#include <chrono>
#include <iostream>
#include <cstdlib>

namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
}

SupermasterReporter::SupermasterReporter(std::string master_id, std::string endpoint,
    std::string region, std::string supermaster_address, ResourceManager& resources)
    : master_id_(std::move(master_id)), endpoint_(std::move(endpoint)), region_(std::move(region)),
      supermaster_address_(std::move(supermaster_address)), resources_(resources),
      outbox_([](const std::string& id) {
          const char* configured = std::getenv("GPU_LB_OUTBOX_PATH");
          return configured && *configured ? std::string(configured) : "master-outbox-" + id + ".pb";
      }(master_id_)) {}

SupermasterReporter::~SupermasterReporter() { stop(); }

bool SupermasterReporter::start() {
    auto channel = grpc::CreateChannel(supermaster_address_, grpc::InsecureChannelCredentials());
    stub_ = gpu::lb::v1::SupermasterService::NewStub(channel);

    gpu::lb::v1::RegisterMasterRequest request;
    *request.mutable_master() = resources_.snapshot(master_id_, endpoint_, region_);
    request.set_protocol_version("1.0");
    gpu::lb::v1::RegisterMasterResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
    auto status = stub_->RegisterMaster(&context, request, &response);
    if (!status.ok() || !response.accepted()) {
        std::cerr << "Supermaster registration failed: "
                  << (status.ok() ? response.message() : status.error_message()) << '\n';
        return false;
    }
    lease_id_ = response.lease_id();
    if (!outbox_.load()) {
        std::cerr << "[Master " << master_id_ << "] completion outbox is corrupt; refusing to overwrite it\n";
        return false;
    }
    if (response.heartbeat_interval_ms()) heartbeat_interval_ms_ = response.heartbeat_interval_ms();
    running_ = true;
    thread_ = std::thread(&SupermasterReporter::run, this);
    std::cout << "Registered with Supermaster; lease=" << lease_id_ << '\n';
    return true;
}

void SupermasterReporter::stop() {
    running_ = false;
    if (thread_.joinable()) thread_.join();
}


bool SupermasterReporter::sendEvent(const gpu::lb::v1::PendingMasterEvent& event) {
    if (!stub_) return false;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    if (event.has_completion()) {
        gpu::lb::v1::ReportTaskCompletionResponse response;
        auto status = stub_->ReportTaskCompletion(&context, event.completion(), &response);
        return status.ok() && response.accepted();
    }
    if (event.has_rejection()) {
        gpu::lb::v1::ReportTaskRejectionResponse response;
        auto status = stub_->ReportTaskRejection(&context, event.rejection(), &response);
        return status.ok() && response.accepted();
    }
    return true;
}

bool SupermasterReporter::reportCompletion(
    const gpu::lb::v1::ReportTaskCompletionRequest& request) {
    gpu::lb::v1::PendingMasterEvent event;
    *event.mutable_completion() = request;
    if (sendEvent(event)) return true;
    const bool persisted = outbox_.push(event);
    if (!persisted) std::cerr << "[Master " << master_id_ << "] failed to persist completion outbox\n";
    return persisted;
}

bool SupermasterReporter::reportRejection(
    const gpu::lb::v1::ReportTaskRejectionRequest& request) {
    gpu::lb::v1::PendingMasterEvent event;
    *event.mutable_rejection() = request;
    if (sendEvent(event)) return true;
    const bool persisted = outbox_.push(event);
    if (!persisted) std::cerr << "[Master " << master_id_ << "] failed to persist rejection outbox\n";
    return persisted;
}

void SupermasterReporter::retryPendingEvents() {
    for (const auto& event : outbox_.snapshot()) {
        if (sendEvent(event)) outbox_.acknowledge(event);
    }
}

void SupermasterReporter::run() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(heartbeat_interval_ms_));
        if (!running_) break;
        retryPendingEvents();

        gpu::lb::v1::MasterHeartbeatRequest heartbeat;
        heartbeat.set_master_id(master_id_);
        heartbeat.set_lease_id(lease_id_);
        heartbeat.set_sequence_number(++sequence_);
        heartbeat.set_timestamp_ms(nowMs());
        gpu::lb::v1::MasterHeartbeatResponse heartbeat_response;
        grpc::ClientContext heartbeat_context;
        heartbeat_context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        auto heartbeat_status = stub_->MasterHeartbeat(&heartbeat_context, heartbeat, &heartbeat_response);
        if (!heartbeat_status.ok() || !heartbeat_response.accepted()) {
            std::cerr << "[Master " << master_id_ << "] heartbeat failed: "
                      << (heartbeat_status.ok() ? heartbeat_response.message()
                                                : heartbeat_status.error_message())
                      << '\n';
            continue;
        }
        std::cout << "[Master " << master_id_ << "] heartbeat sent"
                  << " | sequence=" << sequence_ << '\n';

        auto info = resources_.snapshot(master_id_, endpoint_, region_);
        gpu::lb::v1::ResourceReportRequest report;
        report.set_master_id(master_id_);
        report.set_lease_id(lease_id_);
        report.set_sequence_number(sequence_);
        report.set_total_slots(info.total_slots());
        report.set_available_slots(info.available_slots());
        report.set_total_gpu_memory_bytes(info.total_gpu_memory_bytes());
        report.set_available_gpu_memory_bytes(info.available_gpu_memory_bytes());
        report.set_average_gpu_utilization(info.average_gpu_utilization());
        report.set_connected_clients(info.connected_clients());
        report.set_timestamp_ms(nowMs());
        for (const auto& gpu : info.gpus()) *report.add_gpus() = gpu;
        report.set_total_cpu_cores(info.total_cpu_cores());
        report.set_available_cpu_cores(info.available_cpu_cores());
        report.set_total_ram_bytes(info.total_ram_bytes());
        report.set_available_ram_bytes(info.available_ram_bytes());

        gpu::lb::v1::ResourceReportResponse report_response;
        grpc::ClientContext report_context;
        report_context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        auto report_status = stub_->ReportResources(&report_context, report, &report_response);
        if (!report_status.ok() || !report_response.accepted()) {
            std::cerr << "[Master " << master_id_ << "] resource report failed: "
                      << (report_status.ok() ? report_response.message()
                                             : report_status.error_message())
                      << '\n';
        } else {
            std::cout << "[Master " << master_id_ << "] resource report sent"
                      << " | GPU slots=" << info.available_slots()
                      << "/" << info.total_slots()
                      << " | free GPU memory="
                      << info.available_gpu_memory_bytes() / (1024 * 1024)
                      << " MiB | average utilization="
                      << info.average_gpu_utilization()
                      << "% | connected clients=" << info.connected_clients()
                      << '\n';
        }
    }
}
