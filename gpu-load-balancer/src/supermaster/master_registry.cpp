#include "supermaster/master_registry.hpp"

bool MasterRegistry::registerMaster(const gpu::lb::v1::MasterInfo& info,
                                    const std::string& lease, std::string& message) {
    if (info.master_id().empty() || lease.empty()) { message = "master_id and lease required"; return false; }
    auto persisted = info;
    persisted.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    if (!store_.saveMaster(persisted, lease)) { message = "database rejected registration"; return false; }
    std::lock_guard lock(mutex_);
    auto& record = masters_[info.master_id()];
    record.info = info;
    record.lease_id = lease;
    record.last_heartbeat = std::chrono::steady_clock::now();
    record.last_heartbeat_sequence = 0;
    record.last_resource_sequence = 0;
    auto reservations = store_.masterReservations(info.master_id());
    record.reserved_slots = reservations.slots;
    record.reserved_memory_bytes = reservations.gpu_memory_bytes;
    record.reserved_cpu_cores = reservations.cpu_cores;
    record.reserved_ram_bytes = reservations.ram_bytes;
    record.gpu_reservations = store_.gpuReservations(info.master_id());
    record.info.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    message = "registered";
    return true;
}

bool MasterRegistry::heartbeat(const std::string& id, const std::string& lease, uint64_t seq) {
    std::lock_guard lock(mutex_);
    auto it = masters_.find(id);
    if (it == masters_.end() || it->second.lease_id != lease || seq <= it->second.last_heartbeat_sequence) return false;
    if (!store_.updateHeartbeat(id, lease, seq)) return false;
    it->second.last_heartbeat_sequence = seq;
    it->second.last_heartbeat = std::chrono::steady_clock::now();
    if (it->second.info.status() == gpu::lb::v1::NODE_STATUS_UNAVAILABLE ||
        it->second.info.status() == gpu::lb::v1::NODE_STATUS_FAILED)
        it->second.info.set_status(gpu::lb::v1::NODE_STATUS_AVAILABLE);
    return true;
}

bool MasterRegistry::updateResources(const gpu::lb::v1::ResourceReportRequest& r, const std::string& lease) {
    std::lock_guard lock(mutex_);
    auto it = masters_.find(r.master_id());
    if (it == masters_.end() || it->second.lease_id != lease ||
        r.sequence_number() <= it->second.last_resource_sequence) return false;
    if (!store_.updateMasterResources(r)) return false;
    auto& rec = it->second;
    rec.last_resource_sequence = r.sequence_number();
    rec.info.set_total_slots(r.total_slots());
    rec.info.set_available_slots(r.available_slots());
    rec.info.set_total_gpu_memory_bytes(r.total_gpu_memory_bytes());
    rec.info.set_available_gpu_memory_bytes(r.available_gpu_memory_bytes());
    rec.info.set_average_gpu_utilization(r.average_gpu_utilization());
    rec.info.set_connected_clients(r.connected_clients());
    rec.info.clear_gpus();
    for (const auto& gpu : r.gpus()) *rec.info.add_gpus() = gpu;
    rec.info.set_total_cpu_cores(r.total_cpu_cores());
    rec.info.set_available_cpu_cores(r.available_cpu_cores());
    rec.info.set_total_ram_bytes(r.total_ram_bytes());
    rec.info.set_available_ram_bytes(r.available_ram_bytes());
    rec.gpu_reservations = store_.gpuReservations(r.master_id());
    rec.info.set_status(r.available_slots() ? gpu::lb::v1::NODE_STATUS_AVAILABLE
        : r.connected_clients() ? gpu::lb::v1::NODE_STATUS_BUSY
                                : gpu::lb::v1::NODE_STATUS_UNAVAILABLE);
    return true;
}

bool MasterRegistry::markUnavailable(const std::string& id) {
    std::lock_guard lock(mutex_);
    auto it = masters_.find(id);
    if (it == masters_.end()) return false;
    if (!store_.markMasterUnavailable(id)) return false;
    it->second.info.set_status(gpu::lb::v1::NODE_STATUS_UNAVAILABLE);
    return true;
}

std::optional<MasterRecord> MasterRegistry::get(const std::string& id) const {
    std::lock_guard lock(mutex_);
    auto it = masters_.find(id);
    if (it == masters_.end()) return std::nullopt;
    return it->second;
}

std::vector<MasterRecord> MasterRegistry::snapshot() const {
    std::lock_guard lock(mutex_);
    std::vector<MasterRecord> out;
    for (const auto& [id, rec] : masters_) out.push_back(rec);
    return out;
}

bool MasterRegistry::reserve(const std::string& id, uint32_t slots, uint64_t memory,
                            uint32_t cpuCores, uint64_t ramBytes,
                            const std::string& gpuClientId, const std::string& gpuDeviceId) {
    std::lock_guard lock(mutex_);
    auto it = masters_.find(id);
    if (it == masters_.end()) return false;
    auto& r = it->second;
    if (r.info.status() != gpu::lb::v1::NODE_STATUS_AVAILABLE || slots != 1) return false;
    if (r.reserved_slots > r.info.available_slots() ||
        slots > r.info.available_slots() - r.reserved_slots) return false;
    if (r.reserved_memory_bytes > r.info.available_gpu_memory_bytes() ||
        memory > r.info.available_gpu_memory_bytes() - r.reserved_memory_bytes) return false;
    if (r.reserved_cpu_cores > r.info.available_cpu_cores() ||
        cpuCores > r.info.available_cpu_cores() - r.reserved_cpu_cores) return false;
    if (r.reserved_ram_bytes > r.info.available_ram_bytes() ||
        ramBytes > r.info.available_ram_bytes() - r.reserved_ram_bytes) return false;
    bool deviceFound = false;
    const auto key = gpuClientId + "\n" + gpuDeviceId;
    for (const auto& gpu : r.info.gpus()) {
        if (gpu.client_id() != gpuClientId || gpu.device_id() != gpuDeviceId) continue;
        deviceFound = true;
        const auto reserved = r.gpu_reservations[key];
        if (!gpu.free_memory_bytes() || reserved.slots >= 1 ||
            reserved.gpu_memory_bytes > gpu.free_memory_bytes() ||
            memory > gpu.free_memory_bytes() - reserved.gpu_memory_bytes) return false;
        break;
    }
    if (!deviceFound) return false;
    r.reserved_slots += slots;
    r.reserved_memory_bytes += memory;
    r.reserved_cpu_cores += cpuCores;
    r.reserved_ram_bytes += ramBytes;
    r.gpu_reservations[key].slots += slots;
    r.gpu_reservations[key].gpu_memory_bytes += memory;
    return true;
}

void MasterRegistry::release(const std::string& id, uint32_t slots, uint64_t memory,
                             uint32_t cpuCores, uint64_t ramBytes,
                             const std::string& gpuClientId, const std::string& gpuDeviceId) {
    std::lock_guard lock(mutex_);
    auto it = masters_.find(id);
    if (it == masters_.end()) return;
    auto& r = it->second;
    r.reserved_slots = slots > r.reserved_slots ? 0 : r.reserved_slots - slots;
    r.reserved_memory_bytes = memory > r.reserved_memory_bytes ? 0 : r.reserved_memory_bytes - memory;
    r.reserved_cpu_cores = cpuCores > r.reserved_cpu_cores ? 0 : r.reserved_cpu_cores - cpuCores;
    r.reserved_ram_bytes = ramBytes > r.reserved_ram_bytes ? 0 : r.reserved_ram_bytes - ramBytes;
    const auto key = gpuClientId + "\n" + gpuDeviceId;
    auto gpu = r.gpu_reservations.find(key);
    if (gpu != r.gpu_reservations.end()) {
        gpu->second.slots = slots > gpu->second.slots ? 0 : gpu->second.slots - slots;
        gpu->second.gpu_memory_bytes = memory > gpu->second.gpu_memory_bytes
            ? 0 : gpu->second.gpu_memory_bytes - memory;
        if (!gpu->second.slots && !gpu->second.gpu_memory_bytes) r.gpu_reservations.erase(gpu);
    }
}
