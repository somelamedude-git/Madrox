#include <grpcpp/grpcpp.h>
#include "master/client_manager.hpp"
#include "master/master_service.hpp"
#include "master/resource_manager.hpp"
#include "master/supermaster_reporter.hpp"
#include "master/task_queue.hpp"
#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <thread>

std::atomic<bool> running{true};
void stopSignal(int) { running = false; }

int main(int argc, char** argv) {
    if (argc != 5) {
        std::cerr << "Usage: master <master_id> <listen_address> <region> <supermaster_address>\n";
        return 1;
    }

    const std::string master_id = argv[1];
    const std::string listen_address = argv[2];
    const std::string region = argv[3];
    const std::string supermaster_address = argv[4];

    ClientManager clients;
    TaskQueue tasks;
    ResourceManager resources(clients);
    SupermasterReporter reporter(master_id, listen_address, region, supermaster_address, resources);
    MasterServiceImpl service(clients, tasks, master_id,
        [&](const gpu::lb::v1::ReportTaskCompletionRequest& request) {
            return reporter.reportCompletion(request);
        },
        [&](const gpu::lb::v1::ReportTaskRejectionRequest& request) {
            return reporter.reportRejection(request);
        });

    grpc::ServerBuilder builder;
    builder.AddListeningPort(listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    if (!server) {
        std::cerr << "Failed to start Master on " << listen_address << '\n';
        return 1;
    }

    std::cout << "Master " << master_id << " listening on " << listen_address << '\n';

    if (!reporter.start()) {
        server->Shutdown();
        return 1;
    }

    std::signal(SIGINT, stopSignal);
    std::signal(SIGTERM, stopSignal);
    std::thread expiry_thread([&] {
        while (running) {
            std::this_thread::sleep_for(std::chrono::seconds(2));
            clients.expireClients(std::chrono::seconds(15));
            service.reapExpiredTasks();
        }
    });

    while (running) std::this_thread::sleep_for(std::chrono::milliseconds(200));
    reporter.stop();
    server->Shutdown();
    if (expiry_thread.joinable()) expiry_thread.join();
    return 0;
}
