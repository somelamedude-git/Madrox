cmake_minimum_required(VERSION 3.20)
project(GPULoadBalancer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(PostgreSQL REQUIRED)

set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/common/proto/gpu_lb.proto)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

set(PROTO_SRC ${GENERATED_DIR}/gpu_lb.pb.cc)
set(PROTO_HDR ${GENERATED_DIR}/gpu_lb.pb.h)
set(GRPC_SRC ${GENERATED_DIR}/gpu_lb.grpc.pb.cc)
set(GRPC_HDR ${GENERATED_DIR}/gpu_lb.grpc.pb.h)

add_custom_command(
    OUTPUT ${PROTO_SRC} ${PROTO_HDR} ${GRPC_SRC} ${GRPC_HDR}
    COMMAND $<TARGET_FILE:protobuf::protoc>
    ARGS
        --proto_path=${CMAKE_CURRENT_SOURCE_DIR}/common/proto
        --cpp_out=${GENERATED_DIR}
        --grpc_out=${GENERATED_DIR}
        --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
        ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
    VERBATIM
)

add_library(gpu_protocol STATIC ${PROTO_SRC} ${GRPC_SRC})
target_include_directories(gpu_protocol PUBLIC ${GENERATED_DIR})
target_link_libraries(gpu_protocol PUBLIC protobuf::libprotobuf gRPC::grpc++)

add_library(master_core STATIC
    src/client_manager.cpp
    src/task_queue.cpp
    src/resource_manager.cpp
    src/master_service.cpp
    src/supermaster_reporter.cpp
    src/durable_outbox.cpp
)
target_include_directories(master_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(master_core PUBLIC gpu_protocol gRPC::grpc++)

add_executable(master src/master_main.cpp)
target_link_libraries(master PRIVATE master_core)

add_executable(simulated_client src/simulated_client.cpp)
target_link_libraries(simulated_client PRIVATE gpu_protocol)

add_library(supermaster_core STATIC
    src/supermaster/master_registry.cpp
    src/supermaster/master_health_tracker.cpp
    src/supermaster/resource_tracker.cpp
    src/supermaster/subtask_queue.cpp
    src/supermaster/master_selector.cpp
    src/supermaster/supermaster_service.cpp
    src/supermaster/dispatch_worker_pool.cpp
    src/supermaster/storage/postgres_store.cpp
)
target_include_directories(supermaster_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(supermaster_core PUBLIC gpu_protocol gRPC::grpc++ PostgreSQL::PostgreSQL)

add_executable(supermaster src/supermaster/supermaster_main.cpp)
target_link_libraries(supermaster PRIVATE supermaster_core)

add_executable(submit_subtasks src/supermaster/submit_subtasks.cpp)
target_link_libraries(submit_subtasks PRIVATE gpu_protocol)


include(CTest)
if(BUILD_TESTING)
    add_executable(scheduler_unit_test tests/scheduler_unit_test.cpp)
    target_link_libraries(scheduler_unit_test PRIVATE master_core supermaster_core)
    add_test(NAME scheduler_unit_test COMMAND scheduler_unit_test)

    add_executable(dispatch_worker_pool_test tests/dispatch_worker_pool_test.cpp)
    target_link_libraries(dispatch_worker_pool_test PRIVATE supermaster_core)
    add_test(NAME dispatch_worker_pool_test COMMAND dispatch_worker_pool_test)

    add_executable(dispatch_grpc_concurrency_test tests/dispatch_grpc_concurrency_test.cpp)
    target_link_libraries(dispatch_grpc_concurrency_test PRIVATE supermaster_core)
    add_test(NAME dispatch_grpc_concurrency_test COMMAND dispatch_grpc_concurrency_test)

    add_executable(postgres_reservation_test tests/postgres_reservation_test.cpp)
    target_link_libraries(postgres_reservation_test PRIVATE supermaster_core PostgreSQL::PostgreSQL)
    add_test(NAME postgres_reservation_test COMMAND postgres_reservation_test)
    set_tests_properties(postgres_reservation_test PROPERTIES SKIP_RETURN_CODE 77)
endif()
