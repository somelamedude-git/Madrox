# Supermaster implementation

This adds a real Supermaster alongside the existing Master implementation.

## Build

```bash
make clean
make
```

## Run

Start the Supermaster:
```bash
make run-supermaster
```

Start each Master in separate terminals:
```bash
make run-master-1
make run-master-2
```

Start simulated clients:
```bash
./build/simulated_client 127.0.0.1:7101 gpu-client-1 ap-south
./build/simulated_client 127.0.0.1:7102 gpu-client-2 ap-south
```

Submit a sample subtask:
```bash
./build/submit_subtasks 127.0.0.1:7000 demo-task 1024
```
The optional third argument is minimum GPU memory in MiB. Further optional arguments are CPU cores, RAM MiB, backend, compute-capability major/minor, and batch count.

## Scheduling behavior

- Masters register with a generated lease and send sequenced heartbeats/resource reports.
- Resource reports include GPU inventory, backend, compute capability, GPU memory/utilization, CPU cores, RAM, and client count.
- The Supermaster filters Masters by reported availability and task requirements.
- Eligible Masters are scored using GPU utilization, GPU-memory pressure, CPU pressure, RAM pressure, and remaining slots.
- Capacity is reserved in both the in-memory registry and PostgreSQL before dispatch.
- Up to 8 compatible subtasks are grouped into one Master RPC; each subtask has its own assignment and reservation.
- Each reservation is pinned to a `(client_id, device_id)` pair. Per-device slot and memory reservations are persisted in PostgreSQL and checked atomically before dispatch.
- The selected GPU identity is carried in the task. The Master validates the exact client/device and only offers that task to the selected GPU client.
- A definite Master rejection is rolled back and requeued. A GPU-client rejection or acknowledgement timeout is reported to the Supermaster, which transactionally releases the Master and per-GPU reservation before globally requeueing the task.
- The Supermaster retries transient RPC failures with the same assignment ID, and the Master treats a repeated identical assignment as idempotent. If the final RPC outcome is still unknown, it retains the reservation rather than risk duplicate execution. A periodic reconciliation loop queries the exact assignment on the Master before releasing anything; unreachable Masters keep their reservations.

## Current scope and limitations

- This is a single-Supermaster scheduling implementation. etcd membership, leases, leader election, and multi-Supermaster failover are not included yet.
- Per-GPU placement and reservation are persisted using the client/device identity. The current model allows one active scheduled slot per physical GPU; this can be generalized later if a client reports multiple concurrent execution slots per device.
- Runtime recovery/reallocation of unfinished tasks after a Master or GPU-client failure is intentionally deferred. Expired unconfirmed dispatches are reconciled against the Master; if the Master is unreachable, reservations are retained until it can be queried. Accepted assignments remain reserved until completion or an explicit rejection.
- The simulated client reports fixed simulated GPU/CPU/RAM telemetry; it is not a hardware utilization simulator.
- Insecure gRPC credentials are for local development only.

## Dynamic scheduling and resource release

### Resource-aware allocation

The Supermaster filters on:

- GPU free memory, backend, and minimum compute capability.
- Available GPU slots.
- Available CPU cores and RAM.
- Master availability and current resource reports.

Eligible Masters are ranked using a weighted score: GPU utilization (45%), GPU-memory pressure (25%), CPU pressure (10%), RAM pressure (10%), and slot pressure (10%). Lower scores are preferred. Reservations are subtracted from reported capacity before selecting and reserving another task.

The scheduler reserves GPU slots, GPU memory, CPU cores, and RAM in PostgreSQL and in the in-memory registry. The database reservation update is transactional and checks the current reported capacity. Up to 8 tasks are sent in one batch RPC; rejected tasks have their reservations rolled back and are requeued.

### Completion and resource release

1. A GPU client submits a completed or failed result to its Master.
2. The Master records the local completion and calls `ReportTaskCompletion` on the Supermaster.
3. PostgreSQL records the result, marks the assignment completed, and releases its GPU-slot, GPU-memory, CPU-core, and RAM reservations in one transaction.
4. The Supermaster releases the same reservation from its in-memory registry only when PostgreSQL confirms that this completion performed the release.
5. Duplicate completion reports are acknowledged but do not release capacity twice.

If the Supermaster is temporarily unreachable, the Master writes completion and rejection notifications to a protobuf-backed local outbox, flushes the file to disk, and retries events from its reporter thread. Events are removed only after the Supermaster confirms them. Set `GPU_LB_OUTBOX_PATH` to place the outbox on a persistent writable volume; the default is `master-outbox-<master-id>.pb` in the Master working directory.

The simulated client reports fixed telemetry. A real GPU client agent must refresh GPU free memory, CPU availability, and RAM availability from the actual host/device.

### Protocol and database migration

The protobuf resource report includes GPU inventory and CPU/RAM capacity fields. PostgreSQL initialization adds missing reservation/capacity columns with `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`; it does not drop existing task data or the Docker volume.

### Build and tests

```bash
make clean
make
make test
```

`make test` runs:

- `scheduler_unit_test`: resource aggregation, Master and GPU-client eligibility filters, least-loaded selection, exact GPU pinning, per-GPU reservation-aware selection, 8-task batch enqueue/idempotency, client rejection and acknowledgement-timeout reporting, reassignment after rejection, and durable completion/rejection outbox recovery across object restarts.
- `postgres_reservation_test`: PostgreSQL aggregate and per-GPU reservation limits, completion release and duplicate-completion protection, rejection release/requeue/idempotency (including delayed duplicate rejection after reassignment), and expired unconfirmed-assignment reconciliation. This test is skipped unless `GPU_LB_TEST_DATABASE_URL` is set.

For the PostgreSQL integration test, create a separate test database and run:

```bash
docker exec -it gpu-lb-postgres sh -lc 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "CREATE DATABASE gpu_load_balancer_test"'
```

Then, in the shell where you run tests, load the existing environment and set `GPU_LB_TEST_DATABASE_URL`. For the default Compose mapping:

```bash
set -a && . ./.env && set +a
export GPU_LB_TEST_DATABASE_URL="host=127.0.0.1 port=5433 dbname=gpu_load_balancer_test user=gpu_lb_user password=$POSTGRES_PASSWORD"
make test
```

The integration test creates uniquely named test rows; use only the dedicated test database for it.

### Local end-to-end run

Start PostgreSQL, one Supermaster, two Masters, and one simulated GPU client per Master in separate terminals:

```bash
make docker-up
make run-supermaster
make run-master-1
make run-master-2
make run-client-1
make run-client-2
```

Submit a task requiring 2 GiB GPU memory, 2 CPU cores, 2 GiB RAM, CUDA, and compute capability 8.0:

```bash
./build/submit_subtasks 127.0.0.1:7000 demo-task 2048 2 2048 cuda 8 0
```

Submit a batch of 8 tasks with the same requirements:

```bash
./build/submit_subtasks 127.0.0.1:7000 batch-demo 2048 2 2048 cuda 8 0 8
```

Try an impossible requirement. The task can be accepted into the pending queue, but the scheduler should not create an assignment or reservation for it:

```bash
./build/submit_subtasks 127.0.0.1:7000 impossible-task 999999 2 2048 cuda 8 0
```

Check the `subtasks` and `assignments` tables to confirm that it remains pending and has no assignment row.

Inspect reservations while tasks are running and after they complete:

```sql
SELECT master_id, available_slots, reserved_slots,
       available_gpu_memory_bytes, reserved_memory_bytes,
       available_cpu_cores, reserved_cpu_cores,
       available_ram_bytes, reserved_ram_bytes
FROM masters;

SELECT task_id, status FROM subtasks ORDER BY created_at DESC;

SELECT task_id, master_id, status, reserved_slots,
       reserved_memory_bytes, reserved_cpu_cores, reserved_ram_bytes
FROM assignments ORDER BY assigned_at DESC;
```

After successful completion, the matching Master reservation counters should return to their prior values. Completed assignment rows remain for audit/history.

## GPU placement, rejection recovery, and durable notifications

- Every GPU is identified by `(client_id, device_id)`. The Supermaster reserves one slot and the requested memory against that exact device before dispatching a task.
- The selected GPU identity is carried with the subtask. The Master only offers the task to that exact client/device pair.
- A client rejection, or an acknowledgement lease timeout, is reported to the Supermaster. The Supermaster transactionally releases the Master and per-GPU reservation and returns the task to the global pending queue. A later assignment can replace the rejected local task record.
- Completion and rejection notifications are written to a protobuf-backed local outbox before the Master acknowledges durable queuing. The reporter retries events and removes them only after the Supermaster confirms them. The default file is `master-outbox-<master-id>.pb` in the Master working directory. Set `GPU_LB_OUTBOX_PATH` to choose another path; use a persistent writable directory in deployments.
- The Supermaster periodically queries the target Master for expired, unconfirmed assignments. It only releases and requeues when the Master confirms the assignment is absent or rejected; if the Master is unreachable, the reservation is retained.

The PostgreSQL integration test now covers per-device reservation limits, completion release/idempotency, rejection release/requeue/idempotency, and expired-assignment reconciliation. The scheduler unit test covers device pinning, client rejection reporting, acknowledgement timeout reporting, reassignment after rejection, and outbox persistence across reporter restarts.


## Concurrent Master Allocation

The Supermaster now has a separate bounded allocation worker pool. The dispatcher
feeds pending subtasks to allocation workers, which independently evaluate eligible
Masters, choose a target Master and GPU device, reserve capacity, persist the
assignment, and prepare a batch. Multiple batches can therefore be selected and
prepared at the same time instead of performing all Master selection in the main
dispatch loop.

Set `GPU_LB_MAX_CONCURRENT_ALLOCATIONS` to configure the maximum number of
simultaneous allocation workers. It defaults to `8` and is clamped to `1..64`.
Allocation and network dispatch have separate limits:
`GPU_LB_MAX_CONCURRENT_DISPATCHES` controls assignment RPC workers.

Selection uses a current registry snapshot, but snapshots can become stale while
other allocation workers are running. The in-memory registry reservation is therefore
checked under its mutex, and PostgreSQL assignment/reservation persistence is
serialized through the store's transaction lock. If a competing worker has already
claimed the selected capacity, the task is returned to the pending queue rather than
being double-allocated.

The resulting pipeline is: parallel Master/GPU selection and batch preparation,
coordinated resource reservation, then parallel assignment RPC dispatch.

## Concurrent Supermaster Dispatch

The Supermaster dispatch loop sends assignment batches concurrently instead of waiting
for each Master RPC to finish before starting the next one. Each in-flight batch runs
in its own worker thread. The number of active dispatch workers is bounded to protect
the Supermaster and downstream Masters.

Set `GPU_LB_MAX_CONCURRENT_DISPATCHES` to configure the maximum number of simultaneous
assignment RPCs. It defaults to `8` and is clamped to the range `1..64`.

Each worker retries a failed assignment RPC up to three times with a short delay. If
all attempts fail, the serialized batch is persisted in PostgreSQL with exponential
backoff. The worker then exits and is joined/reaped by the dispatcher; a later retry
uses a fresh worker thread. The persistent retry queue is bounded to 256 batches.
Overflow and retry exhaustion move batches into a PostgreSQL dead-letter table while
keeping assignment reservations safe for lease reconciliation.

The dispatcher uses the same bounded pool for expired-assignment status checks, so
reconciliation no longer blocks new assignment RPCs. On shutdown, active RPCs are
cancelled and workers are joined. Periodic `[DispatchMetrics]` logs expose throughput,
latency, queue depth, retries, worker utilization and reconciliation outcomes.

The `dispatch_worker_pool_test` verifies concurrency limits, worker reaping, capacity
reuse and cancellation. `dispatch_grpc_concurrency_test` verifies concurrent real gRPC
assignment and assignment-status RPCs against two in-process Master services.

## Dispatcher concurrency and reliability

The Supermaster uses a bounded allocation worker pool plus a bounded dispatch/reconciliation worker pool. Configure allocation concurrency with `GPU_LB_MAX_CONCURRENT_ALLOCATIONS` (1–64, default 8) and assignment/reconciliation concurrency with `GPU_LB_MAX_CONCURRENT_DISPATCHES` (1–64, default 8). Assignment workers use three RPC attempts per worker with short retry delays. After ten failed worker rounds, a batch is moved to the PostgreSQL `dispatch_dead_letters` table.

Retry batches are stored in PostgreSQL (`dispatch_retry_queue`) with the serialized assignment request, target Master, retry count, and next retry time. Due rows are claimed transactionally for 30 seconds so the dispatcher does not launch the same retry repeatedly. A successful retry removes its row. If the retry queue reaches 256 rows, the new batch is moved to the dead-letter table; its assignment reservation remains protected and the expired-assignment reconciler can safely recover it.

The worker pool supports cancellation. On Supermaster shutdown, active gRPC calls receive `TryCancel`, retry waits stop, and the dispatcher joins all worker threads before exiting. Reconciliation RPCs run concurrently through the same bounded pool instead of blocking the dispatch loop.

Every ten seconds the Supermaster emits `[DispatchMetrics]` with dispatch throughput, active worker count, pending task depth, persistent retry depth, RPC attempts, retries, dead letters/overflows, reconciliation outcomes, and dispatch latency. These are operational logs, not a user-facing metrics endpoint.

Tests include worker-pool concurrency/limit/cancellation checks, real concurrent gRPC `AssignTasks` calls against two in-process Master servers, and PostgreSQL retry persistence/claim/dead-letter/overflow checks in `postgres_reservation_test`.
