#include "supermaster/dispatch_worker_pool.hpp"
#include <algorithm>
#include <utility>

void DispatchCancellation::cancel() {
    cancelled_.store(true);
    std::lock_guard lock(mutex_);
    if (callback_) callback_();
}

void DispatchCancellation::setCancelCallback(std::function<void()> callback) {
    std::lock_guard lock(mutex_);
    callback_ = std::move(callback);
    if (cancelled_.load() && callback_) callback_();
}

void DispatchCancellation::clearCancelCallback() {
    std::lock_guard lock(mutex_);
    callback_ = {};
}

DispatchWorkerPool::DispatchWorkerPool(size_t limit) : limit_(std::max<size_t>(1, limit)) {}

DispatchWorkerPool::~DispatchWorkerPool() {
    shutdown();
}

void DispatchWorkerPool::reapLocked() {
    auto it = workers_.begin();
    while (it != workers_.end()) {
        if (it->done->load()) {
            if (it->thread.joinable()) it->thread.join();
            it = workers_.erase(it);
        } else {
            ++it;
        }
    }
}

bool DispatchWorkerPool::submit(std::function<void(const std::shared_ptr<DispatchCancellation>&)> work) {
    std::lock_guard lock(mutex_);
    if (stopped_) return false;
    reapLocked();
    size_t activeCount = 0;
    for (const auto& worker : workers_)
        if (!worker.done->load()) ++activeCount;
    if (activeCount >= limit_) return false;
    auto done = std::make_shared<std::atomic<bool>>(false);
    auto cancellation = std::make_shared<DispatchCancellation>();
    workers_.push_back({std::thread([work = std::move(work), done, cancellation]() mutable {
        try { work(cancellation); } catch (...) {}
        done->store(true);
    }), done, cancellation});
    return true;
}

size_t DispatchWorkerPool::active() {
    std::lock_guard lock(mutex_);
    reapLocked();
    size_t count = 0;
    for (const auto& worker : workers_)
        if (!worker.done->load()) ++count;
    return count;
}

void DispatchWorkerPool::shutdown() {
    std::vector<Worker> workers;
    {
        std::lock_guard lock(mutex_);
        if (stopped_) return;
        stopped_ = true;
        for (auto& worker : workers_) worker.cancellation->cancel();
        workers.swap(workers_);
    }
    for (auto& worker : workers)
        if (worker.thread.joinable()) worker.thread.join();
}
