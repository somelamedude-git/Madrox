#pragma once
#include "gpu_lb.grpc.pb.h"
#include <chrono>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

class ClientManager {
public:
    struct Entry {
        gpu::lb::v1::ClientInfo info;
        std::chrono::steady_clock::time_point last_seen;
        uint64_t last_sequence = 0;
        uint32_t available_cpu_cores = 0;
    };

    bool registerClient(const gpu::lb::v1::ClientInfo& info);
    bool heartbeat(const gpu::lb::v1::ClientHeartbeatRequest& request);
    std::optional<Entry> get(const std::string& id) const;
    std::vector<Entry> snapshot() const;
    void expireClients(std::chrono::seconds timeout);
    bool hasAvailableClientFor(const gpu::lb::v1::Subtask& task) const;

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, Entry> clients_;
};
