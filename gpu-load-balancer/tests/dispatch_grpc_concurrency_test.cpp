#include "gpu_lb.grpc.pb.h"
#include "supermaster/dispatch_worker_pool.hpp"
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

struct SharedState {
    std::mutex mutex;
    std::condition_variable condition;
    int active = 0;
    int maximum = 0;
    int completed = 0;
    int status_active = 0;
    int status_maximum = 0;
    int status_completed = 0;
};

class TestMaster final : public gpu::lb::v1::MasterService::Service {
public:
    explicit TestMaster(SharedState& state) : state_(state) {}
    grpc::Status AssignTasks(grpc::ServerContext*, const gpu::lb::v1::AssignTasksRequest* request,
                             gpu::lb::v1::AssignTasksResponse* response) override {
        {
            std::unique_lock lock(state_.mutex);
            ++state_.active;
            if (state_.active > state_.maximum) state_.maximum = state_.active;
            state_.condition.notify_all();
            state_.condition.wait_for(lock, std::chrono::seconds(2), [&] { return state_.active >= 2; });
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        response->set_assignment_id(request->assignment_id());
        {
            std::lock_guard lock(state_.mutex);
            --state_.active;
            ++state_.completed;
        }
        state_.condition.notify_all();
        return grpc::Status::OK;
    }
    grpc::Status GetAssignmentStatus(grpc::ServerContext*,
        const gpu::lb::v1::GetAssignmentStatusRequest*,
        gpu::lb::v1::GetAssignmentStatusResponse* response) override {
        {
            std::unique_lock lock(state_.mutex);
            ++state_.status_active;
            if (state_.status_active > state_.status_maximum)
                state_.status_maximum = state_.status_active;
            state_.condition.notify_all();
            state_.condition.wait_for(lock, std::chrono::seconds(2),
                                      [&] { return state_.status_active >= 2; });
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        response->set_found(true);
        response->set_status(gpu::lb::v1::TASK_STATUS_RUNNING);
        {
            std::lock_guard lock(state_.mutex);
            --state_.status_active;
            ++state_.status_completed;
        }
        state_.condition.notify_all();
        return grpc::Status::OK;
    }
private:
    SharedState& state_;
};

int main() {
    SharedState state;
    TestMaster serviceA(state), serviceB(state);
    int portA = 0, portB = 0;
    grpc::ServerBuilder builderA, builderB;
    builderA.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &portA);
    builderA.RegisterService(&serviceA);
    builderB.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &portB);
    builderB.RegisterService(&serviceB);
    auto serverA = builderA.BuildAndStart();
    auto serverB = builderB.BuildAndStart();
    assert(serverA && serverB && portA > 0 && portB > 0);

    DispatchWorkerPool pool(2);
    auto invoke = [](std::string endpoint, std::string id) {
        auto channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
        auto stub = gpu::lb::v1::MasterService::NewStub(channel);
        gpu::lb::v1::AssignTasksRequest request;
        request.set_assignment_id(id);
        gpu::lb::v1::AssignTasksResponse response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        return stub->AssignTasks(&context, request, &response).ok();
    };
    std::atomic<int> successes{0};
    assert(pool.submit([&](const std::shared_ptr<DispatchCancellation>& token) {
        if (!token->cancelled() && invoke("127.0.0.1:" + std::to_string(portA), "a")) ++successes;
    }));
    assert(pool.submit([&](const std::shared_ptr<DispatchCancellation>& token) {
        if (!token->cancelled() && invoke("127.0.0.1:" + std::to_string(portB), "b")) ++successes;
    }));
    for (int i = 0; i < 300 && successes.load() != 2; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    assert(successes.load() == 2);
    for (int i = 0; i < 100 && pool.active() != 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    {
        std::lock_guard lock(state.mutex);
        assert(state.maximum >= 2);
        assert(state.completed == 2);
    }

    auto reconcile = [](std::string endpoint) {
        auto channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
        auto stub = gpu::lb::v1::MasterService::NewStub(channel);
        gpu::lb::v1::GetAssignmentStatusRequest request;
        gpu::lb::v1::GetAssignmentStatusResponse response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        return stub->GetAssignmentStatus(&context, request, &response).ok();
    };
    std::atomic<int> reconciled{0};
    assert(pool.submit([&](const std::shared_ptr<DispatchCancellation>& token) {
        if (!token->cancelled() && reconcile("127.0.0.1:" + std::to_string(portA))) ++reconciled;
    }));
    assert(pool.submit([&](const std::shared_ptr<DispatchCancellation>& token) {
        if (!token->cancelled() && reconcile("127.0.0.1:" + std::to_string(portB))) ++reconciled;
    }));
    for (int i = 0; i < 300 && reconciled.load() != 2; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    assert(reconciled.load() == 2);
    for (int i = 0; i < 100 && pool.active() != 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    pool.shutdown();
    serverA->Shutdown();
    serverB->Shutdown();
    {
        std::lock_guard lock(state.mutex);
        assert(state.status_maximum >= 2);
        assert(state.status_completed == 2);
    }
}
