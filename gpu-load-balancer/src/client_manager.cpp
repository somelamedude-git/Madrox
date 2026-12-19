#include "master/client_manager.hpp"
#include <utility>

bool ClientManager::registerClient(const gpu::lb::v1::ClientInfo& info) {
    if (info.client_id().empty() || info.gpus().empty()) return false;
    std::lock_guard lock(mutex_);
    auto now = std::chrono::steady_clock::now();
    auto normalized = info;
    for (int i = 0; i < normalized.gpus_size(); ++i)
        if (normalized.mutable_gpus(i)->device_id().empty())
            normalized.mutable_gpus(i)->set_device_id("gpu-" + std::to_string(i));
    auto it = clients_.find(info.client_id());
    if (it == clients_.end()) {
        clients_.emplace(info.client_id(), Entry{normalized, now, 0, info.available_cpu_cores()});
    } else {
        it->second.info = normalized;
        it->second.available_cpu_cores = info.available_cpu_cores();
        it->second.last_sequence = 0;
        it->second.last_seen = now;
    }
    return true;
}

bool ClientManager::heartbeat(const gpu::lb::v1::ClientHeartbeatRequest& request) {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(request.client_id());
    if (it == clients_.end() || request.sequence_number() <= it->second.last_sequence) return false;
    it->second.last_sequence = request.sequence_number();
    it->second.last_seen = std::chrono::steady_clock::now();
    it->second.info.set_status(request.status());
    it->second.info.clear_gpus();
    for (int i = 0; i < request.gpus_size(); ++i) {
        auto gpu = request.gpus(i);
        if (gpu.device_id().empty()) gpu.set_device_id("gpu-" + std::to_string(i));
        *it->second.info.add_gpus() = std::move(gpu);
    }
    it->second.available_cpu_cores = request.available_cpu_cores();
    it->second.info.set_available_cpu_cores(request.available_cpu_cores());
    it->second.info.set_available_ram_bytes(request.available_ram_bytes());
    return true;
}

std::optional<ClientManager::Entry> ClientManager::get(const std::string& id) const {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(id);
    if (it == clients_.end()) return std::nullopt;
    return it->second;
}

std::vector<ClientManager::Entry> ClientManager::snapshot() const {
    std::lock_guard lock(mutex_);
    std::vector<Entry> result;
    result.reserve(clients_.size());
    for (const auto& [id, entry] : clients_) result.push_back(entry);
    return result;
}

void ClientManager::expireClients(std::chrono::seconds timeout) {
    std::lock_guard lock(mutex_);
    const auto now = std::chrono::steady_clock::now();
    for (auto& [id, entry] : clients_) {
        if (now - entry.last_seen > timeout)
            entry.info.set_status(gpu::lb::v1::NODE_STATUS_UNAVAILABLE);
    }
}


bool ClientManager::hasAvailableClientFor(const gpu::lb::v1::Subtask& task) const {
    std::lock_guard lock(mutex_);
    for (const auto& item : clients_) {
        const auto& entry = item.second;
        const auto& client = entry.info;
        if (client.status() != gpu::lb::v1::NODE_STATUS_AVAILABLE) continue;
        if (!task.assigned_gpu_client_id().empty() &&
            client.client_id() != task.assigned_gpu_client_id()) continue;
        if (!task.has_requirements()) {
            if (task.assigned_gpu_device_id().empty()) return true;
            for (const auto& gpu : client.gpus())
                if (gpu.device_id() == task.assigned_gpu_device_id() && gpu.free_memory_bytes() > 0) return true;
            continue;
        }
        const auto& req = task.requirements();
        const uint32_t cpu = entry.available_cpu_cores;
        if (cpu < req.minimum_cpu_cores() || client.available_ram_bytes() < req.minimum_ram_bytes()) continue;
        for (const auto& gpu : client.gpus()) {
            if (!task.assigned_gpu_device_id().empty() && gpu.device_id() != task.assigned_gpu_device_id()) continue;
            if (gpu.free_memory_bytes() == 0 || gpu.free_memory_bytes() < req.minimum_gpu_memory_bytes()) continue;
            if (gpu.compute_capability_major() < req.minimum_compute_capability_major()) continue;
            if (gpu.compute_capability_major() == req.minimum_compute_capability_major() &&
                gpu.compute_capability_minor() < req.minimum_compute_capability_minor()) continue;
            bool backendMatch = req.supported_backends_size() == 0;
            for (auto backend : req.supported_backends())
                if (backend == gpu.backend()) backendMatch = true;
            if (backendMatch) return true;
        }
    }
    return false;
}
