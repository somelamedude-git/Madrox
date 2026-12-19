#include <grpcpp/grpcpp.h>
#include "gpu_lb.grpc.pb.h"
#include <chrono>
#include <iostream>
#include <thread>

namespace {
uint64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
}

int main(int argc, char** argv) {
    if (argc != 4) {
        std::cerr << "Usage: simulated_client <master_address> <client_id> <region>\n";
        return 1;
    }
    const std::string address = argv[1], client_id = argv[2], region = argv[3];
    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    auto stub = gpu::lb::v1::MasterService::NewStub(channel);

    gpu::lb::v1::RegisterClientRequest registration;
    auto* client = registration.mutable_client();
    client->set_client_id(client_id);
    client->set_hostname(client_id);
    client->set_region(region);
    client->set_cpu_cores(8);
    client->set_available_cpu_cores(8);
    client->set_total_ram_bytes(16ULL * 1024 * 1024 * 1024);
    client->set_available_ram_bytes(12ULL * 1024 * 1024 * 1024);
    client->set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    auto* gpu = client->add_gpus();
    gpu->set_device_id(client_id + "-gpu0");
    gpu->set_name("Simulated NVIDIA GPU");
    gpu->set_vendor("NVIDIA");
    gpu->set_total_memory_bytes(12ULL * 1024 * 1024 * 1024);
    gpu->set_free_memory_bytes(10ULL * 1024 * 1024 * 1024);
    gpu->set_compute_capability_major(8);
    gpu->set_compute_capability_minor(6);
    gpu->set_backend(gpu::lb::v1::COMPUTE_BACKEND_CUDA);
    gpu->set_utilization_percent(5.0);

    gpu::lb::v1::RegisterClientResponse registration_response;
    grpc::ClientContext registration_context;
    auto status = stub->RegisterClient(&registration_context, registration, &registration_response);
    if (!status.ok() || !registration_response.accepted()) {
        std::cerr << "Registration failed: " << (status.ok() ? registration_response.message() : status.error_message()) << '\n';
        return 1;
    }
    std::cout << client_id << " registered with " << address << '\n';

    uint64_t sequence = 0;
    while (true) {
        gpu::lb::v1::ClientHeartbeatRequest heartbeat;
        heartbeat.set_client_id(client_id);
        heartbeat.set_sequence_number(++sequence);
        heartbeat.set_timestamp_ms(nowMs());
        heartbeat.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
        *heartbeat.add_gpus() = *gpu;
        heartbeat.set_available_cpu_cores(8);
        heartbeat.set_available_ram_bytes(12ULL * 1024 * 1024 * 1024);
        gpu::lb::v1::ClientHeartbeatResponse heartbeat_response;
        grpc::ClientContext heartbeat_context;
        auto heartbeat_status = stub->ClientHeartbeat(&heartbeat_context, heartbeat, &heartbeat_response);
        if (!heartbeat_status.ok() || !heartbeat_response.accepted()) {
            std::cerr << "[GPU Client " << client_id << "] heartbeat failed: "
                      << (heartbeat_status.ok() ? heartbeat_response.message()
                                                : heartbeat_status.error_message())
                      << '\n';
        } else {
            std::cout << "[GPU Client " << client_id << "] heartbeat sent"
                      << " | sequence=" << sequence << '\n';
        }

        gpu::lb::v1::PullTaskRequest pull;
        pull.set_client_id(client_id);
        gpu::lb::v1::PullTaskResponse task_response;
        grpc::ClientContext pull_context;
        status = stub->PullTask(&pull_context, pull, &task_response);
        if (status.ok() && task_response.task_available()) {
            const auto task_id = task_response.task().task_id();
            std::cout << client_id << " received task " << task_id << '\n';

            gpu::lb::v1::AcknowledgeTaskRequest ack;
            ack.set_client_id(client_id);
            ack.set_task_id(task_id);
            ack.set_accepted(true);
            gpu::lb::v1::AcknowledgeTaskResponse ack_response;
            grpc::ClientContext ack_context;
            auto ack_status = stub->AcknowledgeTask(&ack_context, ack, &ack_response);
            if (!ack_status.ok() || !ack_response.accepted()) {
                std::cerr << "[GPU Client " << client_id << "] task acknowledgement failed for "
                          << task_id << ": "
                          << (ack_status.ok() ? ack_response.message() : ack_status.error_message())
                          << '\n';
                continue;
            }

            std::this_thread::sleep_for(std::chrono::seconds(2));

            gpu::lb::v1::SubmitTaskResultRequest result;
            result.set_client_id(client_id);
            result.set_task_id(task_id);
            result.set_status(gpu::lb::v1::TASK_STATUS_COMPLETED);
            result.set_execution_time_ms(2000);
            gpu::lb::v1::SubmitTaskResultResponse result_response;
            grpc::ClientContext result_context;
            auto result_status = stub->SubmitTaskResult(&result_context, result, &result_response);
            if (!result_status.ok() || !result_response.accepted()) {
                std::cerr << "[GPU Client " << client_id << "] result submission pending for "
                          << task_id << ": "
                          << (result_status.ok() ? result_response.message() : result_status.error_message())
                          << '\n';
            } else {
                std::cout << client_id << " completed task " << task_id << '\n';
            }
        }
        std::this_thread::sleep_for(std::chrono::seconds(3));
    }
}
