#pragma once
#include "gpu_lb.pb.h"
#include "supermaster/storage/postgres_store.hpp"
#include <chrono>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

struct MasterRecord {
    gpu::lb::v1::MasterInfo info;
    std::string lease_id;
    std::chrono::steady_clock::time_point last_heartbeat;
    uint64_t last_heartbeat_sequence = 0;
    uint64_t last_resource_sequence = 0;
    uint32_t reserved_slots = 0;
    uint64_t reserved_memory_bytes = 0;
    uint32_t reserved_cpu_cores = 0;
    uint64_t reserved_ram_bytes = 0;
    std::unordered_map<std::string, ResourceReservation> gpu_reservations;
};

class MasterRegistry {
public:
    explicit MasterRegistry(PostgresStore& store) : store_(store) {}
    bool registerMaster(const gpu::lb::v1::MasterInfo&, const std::string&, std::string&);
    bool heartbeat(const std::string&, const std::string&, uint64_t);
    bool updateResources(const gpu::lb::v1::ResourceReportRequest&, const std::string&);
    bool markUnavailable(const std::string&);
    std::optional<MasterRecord> get(const std::string&) const;
    std::vector<MasterRecord> snapshot() const;
    bool reserve(const std::string&, uint32_t, uint64_t, uint32_t, uint64_t,
                 const std::string&, const std::string&);
    void release(const std::string&, uint32_t, uint64_t, uint32_t, uint64_t,
                 const std::string&, const std::string&);
private:
    PostgresStore& store_;
    mutable std::mutex mutex_;
    std::unordered_map<std::string, MasterRecord> masters_;
};
