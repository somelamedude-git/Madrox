#include "supermaster/dispatch_worker_pool.hpp"
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

int main() {
    DispatchCancellation cancellation;
    bool cancelCallbackCalled = false;
    cancellation.setCancelCallback([&] { cancelCallbackCalled = true; });
    cancellation.cancel();
    assert(cancellation.cancelled());
    assert(cancelCallbackCalled);
    cancellation.clearCancelCallback();

    DispatchWorkerPool pool(2);
    std::mutex mutex;
    std::condition_variable condition;
    bool release = false;
    int started = 0;
    std::atomic<int> active{0};
    std::atomic<int> maximum{0};

    auto work = [&] {
        int current = ++active;
        int observed = maximum.load();
        while (current > observed && !maximum.compare_exchange_weak(observed, current)) {}
        {
            std::lock_guard lock(mutex);
            ++started;
        }
        condition.notify_all();
        {
            std::unique_lock lock(mutex);
            condition.wait(lock, [&] { return release; });
        }
        --active;
    };

    assert(pool.submit([&](const std::shared_ptr<DispatchCancellation>&) { work(); }));
    assert(pool.submit([&](const std::shared_ptr<DispatchCancellation>&) { work(); }));
    {
        std::unique_lock lock(mutex);
        condition.wait_for(lock, std::chrono::seconds(2), [&] { return started == 2; });
    }
    assert(started == 2);
    assert(pool.active() == 2);
    assert(!pool.submit([&](const std::shared_ptr<DispatchCancellation>&) { work(); }));
    assert(maximum.load() == 2);

    {
        std::lock_guard lock(mutex);
        release = true;
    }
    condition.notify_all();

    for (int i = 0; i < 100 && pool.active() != 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    assert(pool.active() == 0);
    assert(pool.submit([](const std::shared_ptr<DispatchCancellation>&) { throw 1; }));
    for (int i = 0; i < 100 && pool.active() != 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    assert(pool.active() == 0);
    assert(pool.submit([](const std::shared_ptr<DispatchCancellation>& token) {
        while (!token->cancelled()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }));
    pool.shutdown();
    assert(!pool.submit([](const std::shared_ptr<DispatchCancellation>&) {}));
}
