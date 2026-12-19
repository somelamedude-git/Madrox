#include "supermaster/master_selector.hpp"
#include <algorithm>
#include <limits>

namespace {
bool supports(const gpu::lb::v1::GPUDevice& gpu, const gpu::lb::v1::TaskRequirements& req,
              const MasterRecord& record) {
    const auto key = gpu.client_id() + "\n" + gpu.device_id();
    const auto it = record.gpu_reservations.find(key);
    const ResourceReservation reserved = it == record.gpu_reservations.end() ? ResourceReservation{} : it->second;
    if (!gpu.free_memory_bytes() || reserved.slots >= 1 ||
        reserved.gpu_memory_bytes > gpu.free_memory_bytes() ||
        gpu.free_memory_bytes() - reserved.gpu_memory_bytes < req.minimum_gpu_memory_bytes()) return false;
    if (gpu.compute_capability_major() < req.minimum_compute_capability_major()) return false;
    if (gpu.compute_capability_major() == req.minimum_compute_capability_major() &&
        gpu.compute_capability_minor() < req.minimum_compute_capability_minor()) return false;
    if (req.supported_backends_size()) {
        bool backend_match = false;
        for (auto backend : req.supported_backends())
            if (backend == gpu.backend()) backend_match = true;
        if (!backend_match) return false;
    }
    return true;
}
}

std::optional<MasterRecord> MasterSelector::select(const gpu::lb::v1::Subtask& task) const {
    return selectFrom(registry_.snapshot(), task);
}

std::optional<MasterRecord> MasterSelector::selectFrom(
    const std::vector<MasterRecord>& records, const gpu::lb::v1::Subtask& task) {
    std::optional<MasterRecord> best;
    double best_score = std::numeric_limits<double>::max();
    const auto* req = task.has_requirements() ? &task.requirements() : nullptr;

    for (const auto& r : records) {
        if (r.info.status() != gpu::lb::v1::NODE_STATUS_AVAILABLE) continue;
        if (r.info.available_slots() <= r.reserved_slots) continue;
        if (r.info.available_gpu_memory_bytes() < r.reserved_memory_bytes) continue;
        if (r.info.available_cpu_cores() < r.reserved_cpu_cores ||
            r.info.available_ram_bytes() < r.reserved_ram_bytes) continue;
        if (req) {
            if (r.info.available_gpu_memory_bytes() - r.reserved_memory_bytes < req->minimum_gpu_memory_bytes()) continue;
            if (r.info.available_cpu_cores() < r.reserved_cpu_cores ||
                r.info.available_cpu_cores() - r.reserved_cpu_cores < req->minimum_cpu_cores()) continue;
            if (r.info.available_ram_bytes() < r.reserved_ram_bytes ||
                r.info.available_ram_bytes() - r.reserved_ram_bytes < req->minimum_ram_bytes()) continue;
            bool gpu_match = false;
            for (const auto& gpu : r.info.gpus())
                if (supports(gpu, *req, r)) { gpu_match = true; break; }
            if (!gpu_match) continue;
        }
        const double utilization = std::clamp(r.info.average_gpu_utilization(), 0.0, 100.0);
        const double free_slots = static_cast<double>(r.info.available_slots() - r.reserved_slots);
        const double memory_capacity = static_cast<double>(r.info.available_gpu_memory_bytes() - r.reserved_memory_bytes);
        const double memory_pressure = r.info.available_gpu_memory_bytes()
            ? 100.0 * (1.0 - memory_capacity / r.info.available_gpu_memory_bytes()) : 100.0;
        const double cpu_capacity = static_cast<double>(r.info.available_cpu_cores());
        const double cpu_free = cpu_capacity - r.reserved_cpu_cores;
        const double cpu_pressure = cpu_capacity > 0 ? 100.0 * (1.0 - cpu_free / cpu_capacity) : 0.0;
        const double ram_capacity = static_cast<double>(r.info.available_ram_bytes());
        const double ram_free = ram_capacity - std::min(ram_capacity, static_cast<double>(r.reserved_ram_bytes));
        const double ram_pressure = ram_capacity > 0 ? 100.0 * (1.0 - ram_free / ram_capacity) : 0.0;
        const double slot_pressure = 100.0 / (free_slots + 1.0);
        const double score = utilization * 0.45 + memory_pressure * 0.25 +
            cpu_pressure * 0.10 + ram_pressure * 0.10 + slot_pressure * 0.10;
        if (score < best_score) { best_score = score; best = r; }
    }
    return best;
}
