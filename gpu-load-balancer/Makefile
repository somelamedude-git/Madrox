BUILD_DIR := build
JOBS := $(shell nproc)
DOCKER_COMPOSE := docker compose
ENV_FILE := .env

.PHONY: all configure build test clean rebuild docker-up docker-down docker-status docker-logs check-env run-supermaster run-master-1 run-master-2 run-client-1 run-client-2 submit-task

all: build

check-env:
	@test -f $(ENV_FILE) || (echo ".env file not found"; exit 1)

configure:
	cmake -S . -B $(BUILD_DIR)

build: configure
	cmake --build $(BUILD_DIR) -j$(JOBS)

test: build
	ctest --test-dir $(BUILD_DIR) --output-on-failure

clean:
	rm -rf $(BUILD_DIR)

rebuild: clean build

docker-up:
	$(DOCKER_COMPOSE) up -d
	$(DOCKER_COMPOSE) ps

docker-down:
	$(DOCKER_COMPOSE) down

docker-status:
	$(DOCKER_COMPOSE) ps

docker-logs:
	$(DOCKER_COMPOSE) logs -f postgres

run-supermaster: check-env
	set -a && . ./$(ENV_FILE) && set +a && ./$(BUILD_DIR)/supermaster 127.0.0.1:7000

run-master-1:
	./$(BUILD_DIR)/master master-1 127.0.0.1:7101 ap-south 127.0.0.1:7000

run-master-2:
	./$(BUILD_DIR)/master master-2 127.0.0.1:7102 ap-south 127.0.0.1:7000

run-client-1:
	./$(BUILD_DIR)/simulated_client 127.0.0.1:7101 gpu-client-1 ap-south

run-client-2:
	./$(BUILD_DIR)/simulated_client 127.0.0.1:7102 gpu-client-2 ap-south

submit-task:
	./$(BUILD_DIR)/submit_subtasks 127.0.0.1:7000 demo-task 1024