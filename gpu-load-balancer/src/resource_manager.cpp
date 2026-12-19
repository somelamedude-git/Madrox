#include "master/resource_manager.hpp"
#include <utility>

gpu::lb::v1::MasterInfo ResourceManager::snapshot(const std::string& id,
    const std::string& endpoint, const std::string& region) const {
    gpu::lb::v1::MasterInfo result;
    result.set_master_id(id);
    result.set_endpoint(endpoint);
    result.set_region(region);

    uint64_t total_memory = 0;
    uint64_t free_memory = 0;
    double utilization_sum = 0.0;
    uint64_t gpu_count = 0;
    uint32_t available_slots = 0;
    uint32_t connected_clients = 0;
    uint32_t total_cpu_cores = 0;
    uint32_t available_cpu_cores = 0;
    uint64_t total_ram = 0;
    uint64_t available_ram = 0;

    for (const auto& entry : clients_.snapshot()) {
        const auto& client = entry.info;
        if (client.status() == gpu::lb::v1::NODE_STATUS_UNAVAILABLE ||
            client.status() == gpu::lb::v1::NODE_STATUS_FAILED) continue;
        ++connected_clients;
        const bool available = client.status() == gpu::lb::v1::NODE_STATUS_AVAILABLE;
        total_cpu_cores += client.cpu_cores();
        if (available) available_cpu_cores += entry.available_cpu_cores;
        total_ram += client.total_ram_bytes();
        if (available) available_ram += client.available_ram_bytes();
        for (int gpuIndex = 0; gpuIndex < client.gpus_size(); ++gpuIndex) {
            const auto& gpu = client.gpus(gpuIndex);
            total_memory += gpu.total_memory_bytes();
            utilization_sum += gpu.utilization_percent();
            ++gpu_count;
            auto reportedGpu = gpu;
            reportedGpu.set_client_id(client.client_id());
            if (reportedGpu.device_id().empty())
                reportedGpu.set_device_id("gpu-" + std::to_string(gpuIndex));
            if (available) {
                free_memory += gpu.free_memory_bytes();
                if (gpu.free_memory_bytes() > 0) ++available_slots;
            } else {
                reportedGpu.set_free_memory_bytes(0);
            }
            *result.add_gpus() = std::move(reportedGpu);
        }
    }

    result.set_total_slots(gpu_count);
    result.set_available_slots(available_slots);
    result.set_total_gpu_memory_bytes(total_memory);
    result.set_available_gpu_memory_bytes(free_memory);
    result.set_average_gpu_utilization(gpu_count ? utilization_sum / gpu_count : 0.0);
    result.set_connected_clients(connected_clients);
    result.set_total_cpu_cores(total_cpu_cores);
    result.set_available_cpu_cores(available_cpu_cores);
    result.set_total_ram_bytes(total_ram);
    result.set_available_ram_bytes(available_ram);
    result.set_status(available_slots ? gpu::lb::v1::NODE_STATUS_AVAILABLE
        : connected_clients ? gpu::lb::v1::NODE_STATUS_BUSY
                             : gpu::lb::v1::NODE_STATUS_UNAVAILABLE);
    return result;
}
