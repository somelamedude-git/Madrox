#pragma once
#include "gpu_lb.pb.h"
#include <mutex>
#include <string>
#include <utility>
#include <vector>

class DurableOutbox {
public:
    explicit DurableOutbox(std::string path) : path_(std::move(path)) {}
    bool load();
    bool push(const gpu::lb::v1::PendingMasterEvent& event);
    std::vector<gpu::lb::v1::PendingMasterEvent> snapshot() const;
    bool acknowledge(const gpu::lb::v1::PendingMasterEvent& event);
private:
    bool persistLocked() const;
    static bool sameEvent(const gpu::lb::v1::PendingMasterEvent&,
                          const gpu::lb::v1::PendingMasterEvent&);
    std::string path_;
    mutable std::mutex mutex_;
    std::vector<gpu::lb::v1::PendingMasterEvent> events_;
};
