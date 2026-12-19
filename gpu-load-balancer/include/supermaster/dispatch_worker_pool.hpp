#pragma once
#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

class DispatchCancellation {
public:
    bool cancelled() const { return cancelled_.load(); }
    void cancel();
    void setCancelCallback(std::function<void()> callback);
    void clearCancelCallback();
private:
    std::atomic<bool> cancelled_{false};
    std::mutex mutex_;
    std::function<void()> callback_;
};

class DispatchWorkerPool {
public:
    explicit DispatchWorkerPool(size_t limit);
    ~DispatchWorkerPool();
    DispatchWorkerPool(const DispatchWorkerPool&) = delete;
    DispatchWorkerPool& operator=(const DispatchWorkerPool&) = delete;
    bool submit(std::function<void(const std::shared_ptr<DispatchCancellation>&)> work);
    size_t active();
    size_t limit() const { return limit_; }
    void shutdown();
private:
    struct Worker {
        std::thread thread;
        std::shared_ptr<std::atomic<bool>> done;
        std::shared_ptr<DispatchCancellation> cancellation;
    };
    void reapLocked();
    size_t limit_;
    mutable std::mutex mutex_;
    std::vector<Worker> workers_;
    bool stopped_ = false;
};
