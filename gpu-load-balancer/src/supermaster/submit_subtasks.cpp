#include <grpcpp/grpcpp.h>
#include "gpu_lb.grpc.pb.h"
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <stdexcept>

namespace {
gpu::lb::v1::ComputeBackend parseBackend(const std::string& name) {
    if (name == "cuda") return gpu::lb::v1::COMPUTE_BACKEND_CUDA;
    if (name == "hip") return gpu::lb::v1::COMPUTE_BACKEND_HIP;
    if (name == "opencl") return gpu::lb::v1::COMPUTE_BACKEND_OPENCL;
    if (name == "webgpu") return gpu::lb::v1::COMPUTE_BACKEND_WEBGPU;
    throw std::invalid_argument("backend must be cuda, hip, opencl, or webgpu");
}
}

int main(int argc, char** argv) {
    if (argc < 3 || argc > 10) {
        std::cerr << "Usage: submit_subtasks <address> <task_id> [gpu_memory_mb] [cpu_cores] [ram_mb] [backend] [compute_major] [compute_minor] [count]\n";
        return 1;
    }

    try {
        const uint64_t gpuMemory = argc > 3 ? std::stoull(argv[3]) * 1024ULL * 1024ULL : 0;
        const uint32_t cpuCores = argc > 4 ? static_cast<uint32_t>(std::stoul(argv[4])) : 0;
        const uint64_t ram = argc > 5 ? std::stoull(argv[5]) * 1024ULL * 1024ULL : 0;
        const auto backend = argc > 6 ? parseBackend(argv[6]) : gpu::lb::v1::COMPUTE_BACKEND_UNSPECIFIED;
        const uint32_t computeMajor = argc > 7 ? static_cast<uint32_t>(std::stoul(argv[7])) : 0;
        const uint32_t computeMinor = argc > 8 ? static_cast<uint32_t>(std::stoul(argv[8])) : 0;
        const uint32_t count = argc > 9 ? static_cast<uint32_t>(std::stoul(argv[9])) : 1;
        if (!count || count > 1000) throw std::invalid_argument("count must be between 1 and 1000");

        auto channel = grpc::CreateChannel(argv[1], grpc::InsecureChannelCredentials());
        auto stub = gpu::lb::v1::SupermasterService::NewStub(channel);
        gpu::lb::v1::SubmitSubtasksRequest request;
        for (uint32_t i = 0; i < count; ++i) {
            auto* task = request.add_subtasks();
            task->set_task_id(count == 1 ? argv[2] : std::string(argv[2]) + "-" + std::to_string(i + 1));
            auto* requirements = task->mutable_requirements();
            requirements->set_minimum_gpu_memory_bytes(gpuMemory);
            requirements->set_minimum_cpu_cores(cpuCores);
            requirements->set_minimum_ram_bytes(ram);
            requirements->set_minimum_compute_capability_major(computeMajor);
            requirements->set_minimum_compute_capability_minor(computeMinor);
            if (backend != gpu::lb::v1::COMPUTE_BACKEND_UNSPECIFIED)
                requirements->add_supported_backends(backend);
        }

        gpu::lb::v1::SubmitSubtasksResponse response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        auto status = stub->SubmitSubtasks(&context, request, &response);
        if (!status.ok()) {
            std::cerr << status.error_message() << '\n';
            return 1;
        }
        std::cout << response.message() << "; accepted=" << response.accepted_count()
                  << "; rejected=" << response.rejected_task_ids_size() << '\n';
        for (const auto& id : response.rejected_task_ids()) std::cout << "rejected: " << id << '\n';
        return response.accepted_count() == static_cast<int>(count) ? 0 : 1;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
