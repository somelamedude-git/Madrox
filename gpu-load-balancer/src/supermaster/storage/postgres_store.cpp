#include "supermaster/storage/postgres_store.hpp"
#include <iomanip>
#include <memory>
#include <limits>
#include <sstream>
#include <utility>
#include <stdexcept>

namespace {
struct PgResultDeleter {
    void operator()(PGresult* result) const {
        if (result) PQclear(result);
    }
};
using Result = std::unique_ptr<PGresult, PgResultDeleter>;

Result execute(PGconn* connection, const std::string& sql) {
    Result result(PQexec(connection, sql.c_str()));
    if (!result || (PQresultStatus(result.get()) != PGRES_COMMAND_OK &&
                    PQresultStatus(result.get()) != PGRES_TUPLES_OK)) {
        std::string error = PQerrorMessage(connection);
        throw std::runtime_error("PostgreSQL query failed: " + error);
    }
    return result;
}

Result executeParams(PGconn* connection, const std::string& sql,
                     const std::vector<std::string>& parameters) {
    std::vector<const char*> values;
    values.reserve(parameters.size());
    for (const auto& parameter : parameters) values.push_back(parameter.c_str());

    Result result(PQexecParams(connection, sql.c_str(),
        static_cast<int>(values.size()), nullptr, values.data(), nullptr, nullptr, 0));

    if (!result || (PQresultStatus(result.get()) != PGRES_COMMAND_OK &&
                    PQresultStatus(result.get()) != PGRES_TUPLES_OK)) {
        std::string error = PQerrorMessage(connection);
        throw std::runtime_error("PostgreSQL parameterized query failed: " + error);
    }
    return result;
}

std::string affectedRows(PGresult* result) {
    return PQcmdTuples(result);
}

bool changedOne(PGresult* result) {
    return affectedRows(result) == "1";
}

std::string value(PGresult* result, int row, int column) {
    if (PQgetisnull(result, row, column)) return {};
    return PQgetvalue(result, row, column);
}

std::string number(uint64_t value) {
    return std::to_string(value);
}

std::string toHex(const std::string& bytes) {
    std::ostringstream out;
    out << std::hex << std::setfill('0');
    for (unsigned char c : bytes) out << std::setw(2) << static_cast<unsigned>(c);
    return out.str();
}

uint64_t parseUnsigned(const std::string& text) {
    return text.empty() ? 0 : std::stoull(text);
}

class Transaction {
public:
    explicit Transaction(PGconn* connection) : connection_(connection) {
        execute(connection_, "BEGIN");
    }
    ~Transaction() {
        if (!finished_) {
            try { execute(connection_, "ROLLBACK"); } catch (...) {}
        }
    }
    void commit() {
        execute(connection_, "COMMIT");
        finished_ = true;
    }
private:
    PGconn* connection_;
    bool finished_ = false;
};
}

PostgresStore::PostgresStore(const std::string& connectionString) {
    connection_ = PQconnectdb(connectionString.c_str());
    if (!connection_ || PQstatus(connection_) != CONNECTION_OK) {
        std::string error = connection_ ? PQerrorMessage(connection_) : "connection allocation failed";
        if (connection_) {
            PQfinish(connection_);
            connection_ = nullptr;
        }
        throw std::runtime_error("could not open PostgreSQL connection: " + error);
    }
}

PostgresStore::~PostgresStore() {
    if (connection_) PQfinish(connection_);
}

void PostgresStore::initialize() {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    execute(connection_, R"SQL(
        CREATE TABLE IF NOT EXISTS masters (
            master_id TEXT PRIMARY KEY,
            endpoint TEXT NOT NULL,
            region TEXT NOT NULL DEFAULT '',
            lease_id TEXT NOT NULL,
            status INTEGER NOT NULL,
            total_slots BIGINT NOT NULL DEFAULT 0,
            available_slots BIGINT NOT NULL DEFAULT 0,
            total_gpu_memory_bytes BIGINT NOT NULL DEFAULT 0,
            available_gpu_memory_bytes BIGINT NOT NULL DEFAULT 0,
            average_gpu_utilization DOUBLE PRECISION NOT NULL DEFAULT 0,
            connected_clients BIGINT NOT NULL DEFAULT 0,
            heartbeat_sequence BIGINT NOT NULL DEFAULT 0,
            resource_sequence BIGINT NOT NULL DEFAULT 0,
            reserved_slots BIGINT NOT NULL DEFAULT 0,
            reserved_memory_bytes BIGINT NOT NULL DEFAULT 0,
            reserved_cpu_cores BIGINT NOT NULL DEFAULT 0,
            reserved_ram_bytes BIGINT NOT NULL DEFAULT 0,
            total_cpu_cores BIGINT NOT NULL DEFAULT 0,
            available_cpu_cores BIGINT NOT NULL DEFAULT 0,
            total_ram_bytes BIGINT NOT NULL DEFAULT 0,
            available_ram_bytes BIGINT NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS reserved_slots BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS reserved_memory_bytes BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS reserved_cpu_cores BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS reserved_ram_bytes BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS total_cpu_cores BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS available_cpu_cores BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS total_ram_bytes BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE masters ADD COLUMN IF NOT EXISTS available_ram_bytes BIGINT NOT NULL DEFAULT 0;
        CREATE TABLE IF NOT EXISTS subtasks (
            task_id TEXT PRIMARY KEY,
            parent_job_id TEXT NOT NULL DEFAULT '',
            priority INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL,
            task_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS subtasks_pending_idx ON subtasks(status, priority DESC, created_at);
        CREATE TABLE IF NOT EXISTS assignments (
            assignment_id TEXT PRIMARY KEY,
            task_id TEXT NOT NULL UNIQUE REFERENCES subtasks(task_id),
            master_id TEXT NOT NULL REFERENCES masters(master_id),
            status TEXT NOT NULL,
            lease_expiry_ms BIGINT NOT NULL,
            reserved_slots INTEGER NOT NULL DEFAULT 1,
            reserved_memory_bytes BIGINT NOT NULL DEFAULT 0,
            reserved_cpu_cores BIGINT NOT NULL DEFAULT 0,
            reserved_ram_bytes BIGINT NOT NULL DEFAULT 0,
            reserved_gpu_client_id TEXT NOT NULL DEFAULT '',
            reserved_gpu_device_id TEXT NOT NULL DEFAULT '',
            assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ
        );
        ALTER TABLE assignments ADD COLUMN IF NOT EXISTS reserved_cpu_cores BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE assignments ADD COLUMN IF NOT EXISTS reserved_ram_bytes BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE assignments ADD COLUMN IF NOT EXISTS reserved_gpu_client_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE assignments ADD COLUMN IF NOT EXISTS reserved_gpu_device_id TEXT NOT NULL DEFAULT '';
        CREATE INDEX IF NOT EXISTS assignments_reconcile_idx ON assignments(status,lease_expiry_ms);
        CREATE TABLE IF NOT EXISTS master_gpu_resources (
            master_id TEXT NOT NULL REFERENCES masters(master_id) ON DELETE CASCADE,
            client_id TEXT NOT NULL,
            device_id TEXT NOT NULL,
            free_memory_bytes BIGINT NOT NULL DEFAULT 0,
            backend INTEGER NOT NULL DEFAULT 0,
            compute_capability_major INTEGER NOT NULL DEFAULT 0,
            compute_capability_minor INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(master_id, client_id, device_id)
        );
        CREATE TABLE IF NOT EXISTS gpu_reservations (
            master_id TEXT NOT NULL,
            client_id TEXT NOT NULL,
            device_id TEXT NOT NULL,
            reserved_slots BIGINT NOT NULL DEFAULT 0,
            reserved_memory_bytes BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY(master_id, client_id, device_id),
            FOREIGN KEY(master_id, client_id, device_id)
                REFERENCES master_gpu_resources(master_id, client_id, device_id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS task_rejections (
            task_id TEXT NOT NULL REFERENCES subtasks(task_id),
            assignment_id TEXT NOT NULL,
            master_id TEXT NOT NULL,
            reason TEXT NOT NULL DEFAULT '',
            reported_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY(task_id,assignment_id)
        );
        CREATE TABLE IF NOT EXISTS dispatch_retry_queue (
            batch_id TEXT PRIMARY KEY,
            master_id TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            payload BYTEA NOT NULL,
            retry_count INTEGER NOT NULL DEFAULT 0,
            next_retry_ms BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS dispatch_retry_due_idx ON dispatch_retry_queue(next_retry_ms);
        CREATE TABLE IF NOT EXISTS dispatch_dead_letters (
            batch_id TEXT PRIMARY KEY,
            master_id TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            payload BYTEA NOT NULL,
            retry_count INTEGER NOT NULL,
            reason TEXT NOT NULL,
            failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS task_results (
            task_id TEXT PRIMARY KEY REFERENCES subtasks(task_id),
            master_id TEXT NOT NULL,
            task_status INTEGER NOT NULL,
            result_uri TEXT NOT NULL DEFAULT '',
            result_sha256 TEXT NOT NULL DEFAULT '',
            execution_time_ms BIGINT NOT NULL DEFAULT 0,
            reported_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    )SQL");

    tx.commit();
}

bool PostgresStore::saveMaster(const gpu::lb::v1::MasterInfo& info, const std::string& lease) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        INSERT INTO masters(master_id, endpoint, region, lease_id, status, total_slots,
            available_slots, total_gpu_memory_bytes, available_gpu_memory_bytes,
            average_gpu_utilization, connected_clients, total_cpu_cores, available_cpu_cores,
            total_ram_bytes, available_ram_bytes, heartbeat_sequence, resource_sequence)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,0,0)
        ON CONFLICT(master_id) DO UPDATE SET endpoint=EXCLUDED.endpoint, region=EXCLUDED.region,
            lease_id=EXCLUDED.lease_id, status=EXCLUDED.status, total_slots=EXCLUDED.total_slots,
            available_slots=EXCLUDED.available_slots,
            total_gpu_memory_bytes=EXCLUDED.total_gpu_memory_bytes,
            available_gpu_memory_bytes=EXCLUDED.available_gpu_memory_bytes,
            average_gpu_utilization=EXCLUDED.average_gpu_utilization,
            connected_clients=EXCLUDED.connected_clients,
            total_cpu_cores=EXCLUDED.total_cpu_cores, available_cpu_cores=EXCLUDED.available_cpu_cores,
            total_ram_bytes=EXCLUDED.total_ram_bytes, available_ram_bytes=EXCLUDED.available_ram_bytes,
            heartbeat_sequence=0, resource_sequence=0, updated_at=NOW()
    )SQL", {info.master_id(), info.endpoint(), info.region(), lease,
        std::to_string(static_cast<int>(info.status())), number(info.total_slots()),
        number(info.available_slots()), number(info.total_gpu_memory_bytes()),
        number(info.available_gpu_memory_bytes()), std::to_string(info.average_gpu_utilization()),
        number(info.connected_clients()), number(info.total_cpu_cores()), number(info.available_cpu_cores()),
        number(info.total_ram_bytes()), number(info.available_ram_bytes())});
    if (!changedOne(result.get())) return false;
    executeParams(connection_, "UPDATE master_gpu_resources SET free_memory_bytes=0 WHERE master_id=$1",
                  {info.master_id()});
    for (const auto& gpu : info.gpus()) {
        executeParams(connection_, R"SQL(
            INSERT INTO master_gpu_resources(master_id,client_id,device_id,free_memory_bytes,
                backend,compute_capability_major,compute_capability_minor)
            VALUES($1,$2,$3,$4::BIGINT,$5::INTEGER,$6::INTEGER,$7::INTEGER)
            ON CONFLICT(master_id,client_id,device_id) DO UPDATE SET
                free_memory_bytes=EXCLUDED.free_memory_bytes, backend=EXCLUDED.backend,
                compute_capability_major=EXCLUDED.compute_capability_major,
                compute_capability_minor=EXCLUDED.compute_capability_minor
        )SQL", {info.master_id(), gpu.client_id(), gpu.device_id(), number(gpu.free_memory_bytes()),
            std::to_string(static_cast<int>(gpu.backend())),
            std::to_string(gpu.compute_capability_major()),
            std::to_string(gpu.compute_capability_minor())});
    }
    tx.commit();
    return true;
}

bool PostgresStore::updateMasterResources(const gpu::lb::v1::ResourceReportRequest& r) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        UPDATE masters SET total_slots=$3::BIGINT, available_slots=$4::BIGINT,
            total_gpu_memory_bytes=$5::BIGINT, available_gpu_memory_bytes=$6::BIGINT,
            average_gpu_utilization=$7::DOUBLE PRECISION, connected_clients=$8::BIGINT,
            status=$9::INTEGER, resource_sequence=$2::BIGINT,
            total_cpu_cores=$11::BIGINT, available_cpu_cores=$12::BIGINT,
            total_ram_bytes=$13::BIGINT, available_ram_bytes=$14::BIGINT, updated_at=NOW()
        WHERE master_id=$1 AND lease_id=$10 AND resource_sequence < $2::BIGINT
    )SQL", {r.master_id(), number(r.sequence_number()), number(r.total_slots()),
        number(r.available_slots()), number(r.total_gpu_memory_bytes()),
        number(r.available_gpu_memory_bytes()), std::to_string(r.average_gpu_utilization()),
        number(r.connected_clients()), std::to_string(static_cast<int>(
            r.available_slots() ? gpu::lb::v1::NODE_STATUS_AVAILABLE :
            r.connected_clients() ? gpu::lb::v1::NODE_STATUS_BUSY :
                                    gpu::lb::v1::NODE_STATUS_UNAVAILABLE)), r.lease_id(),
        number(r.total_cpu_cores()), number(r.available_cpu_cores()),
        number(r.total_ram_bytes()), number(r.available_ram_bytes())});
    if (!changedOne(result.get())) return false;
    executeParams(connection_, "UPDATE master_gpu_resources SET free_memory_bytes=0 WHERE master_id=$1", {r.master_id()});
    for (const auto& gpu : r.gpus()) {
        executeParams(connection_, R"SQL(
            INSERT INTO master_gpu_resources(master_id,client_id,device_id,free_memory_bytes,
                backend,compute_capability_major,compute_capability_minor)
            VALUES($1,$2,$3,$4::BIGINT,$5::INTEGER,$6::INTEGER,$7::INTEGER)
            ON CONFLICT(master_id,client_id,device_id) DO UPDATE SET
                free_memory_bytes=EXCLUDED.free_memory_bytes, backend=EXCLUDED.backend,
                compute_capability_major=EXCLUDED.compute_capability_major,
                compute_capability_minor=EXCLUDED.compute_capability_minor
        )SQL", {r.master_id(), gpu.client_id(), gpu.device_id(), number(gpu.free_memory_bytes()),
            std::to_string(static_cast<int>(gpu.backend())),
            std::to_string(gpu.compute_capability_major()),
            std::to_string(gpu.compute_capability_minor())});
    }
    tx.commit();
    return true;
}

bool PostgresStore::updateHeartbeat(const std::string& id, const std::string& lease, uint64_t sequence) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        UPDATE masters SET heartbeat_sequence=$3::BIGINT, updated_at=NOW()
        WHERE master_id=$1 AND lease_id=$2 AND heartbeat_sequence < $3::BIGINT
    )SQL", {id, lease, number(sequence)});
    tx.commit();
    return changedOne(result.get());
}

bool PostgresStore::markMasterUnavailable(const std::string& id) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_,
        "UPDATE masters SET status=$2::INTEGER, updated_at=NOW() WHERE master_id=$1",
        {id, std::to_string(static_cast<int>(gpu::lb::v1::NODE_STATUS_UNAVAILABLE))});
    tx.commit();
    return changedOne(result.get());
}

ResourceReservation PostgresStore::masterReservations(const std::string& id) {
    std::lock_guard lock(mutex_);
    auto rows = executeParams(connection_,
        "SELECT reserved_slots, reserved_memory_bytes, reserved_cpu_cores, reserved_ram_bytes FROM masters WHERE master_id=$1", {id});
    if (PQntuples(rows.get()) == 0) return {};
    return {static_cast<uint32_t>(parseUnsigned(value(rows.get(), 0, 0))),
            parseUnsigned(value(rows.get(), 0, 1)),
            static_cast<uint32_t>(parseUnsigned(value(rows.get(), 0, 2))),
            parseUnsigned(value(rows.get(), 0, 3))};
}

std::unordered_map<std::string, ResourceReservation> PostgresStore::gpuReservations(const std::string& id) {
    std::lock_guard lock(mutex_);
    auto rows = executeParams(connection_,
        "SELECT client_id,device_id,reserved_slots,reserved_memory_bytes FROM gpu_reservations WHERE master_id=$1", {id});
    std::unordered_map<std::string, ResourceReservation> reservations;
    for (int i = 0; i < PQntuples(rows.get()); ++i) {
        ResourceReservation reservation;
        reservation.slots = static_cast<uint32_t>(parseUnsigned(value(rows.get(), i, 2)));
        reservation.gpu_memory_bytes = parseUnsigned(value(rows.get(), i, 3));
        reservations[value(rows.get(), i, 0) + "\n" + value(rows.get(), i, 1)] = reservation;
    }
    return reservations;
}

std::vector<gpu::lb::v1::Subtask> PostgresStore::loadPendingTasks() {
    std::lock_guard lock(mutex_);
    auto rows = execute(connection_,
        "SELECT encode(task_data, 'hex') FROM subtasks WHERE status=1 ORDER BY priority DESC, created_at");
    std::vector<gpu::lb::v1::Subtask> tasks;
    for (int i = 0; i < PQntuples(rows.get()); ++i) {
        std::string hex = value(rows.get(), i, 0);
        std::string bytes;
        bytes.reserve(hex.size() / 2);
        for (size_t j = 0; j + 1 < hex.size(); j += 2)
            bytes.push_back(static_cast<char>(std::stoi(hex.substr(j, 2), nullptr, 16)));
        gpu::lb::v1::Subtask task;
        if (!task.ParseFromString(bytes))
            throw std::runtime_error("invalid serialized subtask in database");
        tasks.push_back(std::move(task));
    }
    return tasks;
}

std::vector<std::string> PostgresStore::enqueueTasks(
    const google::protobuf::RepeatedPtrField<gpu::lb::v1::Subtask>& tasks) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    std::vector<std::string> rejected;
    for (const auto& task : tasks) {
        if (task.task_id().empty()) {
            rejected.push_back(task.task_id());
            continue;
        }
        std::string bytes;
        if (!task.SerializeToString(&bytes)) {
            rejected.push_back(task.task_id());
            continue;
        }
        auto result = executeParams(connection_, R"SQL(
            INSERT INTO subtasks(task_id,parent_job_id,priority,status,task_data)
            VALUES($1,$2,$3::INTEGER,1,decode($4,'hex'))
            ON CONFLICT(task_id) DO NOTHING RETURNING task_id
        )SQL", {task.task_id(), task.parent_job_id(), std::to_string(task.priority()), toHex(bytes)});
        if (PQntuples(result.get()) == 0) rejected.push_back(task.task_id());
    }
    tx.commit();
    return rejected;
}

bool PostgresStore::assignTask(const gpu::lb::v1::Subtask& task, const std::string& masterId,
                               const std::string& assignmentId, uint64_t leaseExpiryMs,
                               uint64_t memoryBytes, uint32_t cpuCores, uint64_t ramBytes,
                               const std::string& gpuClientId, const std::string& gpuDeviceId) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto masterUpdate = executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=reserved_slots+1,
            reserved_memory_bytes=reserved_memory_bytes+$2::BIGINT,
            reserved_cpu_cores=reserved_cpu_cores+$3::BIGINT,
            reserved_ram_bytes=reserved_ram_bytes+$4::BIGINT, updated_at=NOW()
        WHERE master_id=$1 AND status=$5::INTEGER
            AND available_slots >= reserved_slots+1
            AND available_gpu_memory_bytes >= reserved_memory_bytes+$2::BIGINT
            AND available_cpu_cores >= reserved_cpu_cores+$3::BIGINT
            AND available_ram_bytes >= reserved_ram_bytes+$4::BIGINT
    )SQL", {masterId, number(memoryBytes), number(cpuCores), number(ramBytes),
        std::to_string(static_cast<int>(gpu::lb::v1::NODE_STATUS_AVAILABLE))});
    if (!changedOne(masterUpdate.get())) return false;

    auto gpuReservation = executeParams(connection_, R"SQL(
        INSERT INTO gpu_reservations(master_id,client_id,device_id,reserved_slots,reserved_memory_bytes)
        SELECT $1,$2,$3,1,$4::BIGINT
        WHERE EXISTS (SELECT 1 FROM master_gpu_resources WHERE master_id=$1
            AND client_id=$2 AND device_id=$3 AND free_memory_bytes >= $4::BIGINT)
        ON CONFLICT(master_id,client_id,device_id) DO UPDATE SET
            reserved_slots=gpu_reservations.reserved_slots+1,
            reserved_memory_bytes=gpu_reservations.reserved_memory_bytes+EXCLUDED.reserved_memory_bytes
        WHERE gpu_reservations.reserved_slots+1 <= 1
          AND gpu_reservations.reserved_memory_bytes+EXCLUDED.reserved_memory_bytes <=
            (SELECT free_memory_bytes FROM master_gpu_resources WHERE master_id=$1
                AND client_id=$2 AND device_id=$3)
        RETURNING device_id
    )SQL", {masterId, gpuClientId, gpuDeviceId, number(memoryBytes)});
    if (PQntuples(gpuReservation.get()) == 0) return false;

    auto taskUpdate = executeParams(connection_,
        "UPDATE subtasks SET status=2, updated_at=NOW() WHERE task_id=$1 AND status=1",
        {task.task_id()});
    if (!changedOne(taskUpdate.get())) return false;

    executeParams(connection_, R"SQL(
        INSERT INTO assignments(assignment_id,task_id,master_id,status,lease_expiry_ms,
                                reserved_slots,reserved_memory_bytes,reserved_cpu_cores,reserved_ram_bytes,
                                reserved_gpu_client_id,reserved_gpu_device_id)
        VALUES($1,$2,$3,'ASSIGNED',$4::BIGINT,1,$5::BIGINT,$6::BIGINT,$7::BIGINT,$8,$9)
    )SQL", {assignmentId, task.task_id(), masterId, number(leaseExpiryMs), number(memoryBytes),
        number(cpuCores), number(ramBytes), gpuClientId, gpuDeviceId});
    tx.commit();
    return true;
}


bool PostgresStore::markTaskAccepted(const std::string& taskId, const std::string& masterId) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_,
        "UPDATE assignments SET status='ACCEPTED' WHERE task_id=$1 AND master_id=$2 AND status='ASSIGNED'",
        {taskId, masterId});
    tx.commit();
    return changedOne(result.get());
}

bool PostgresStore::requeueTask(const std::string& taskId, const std::string& masterId, uint64_t) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto assignment = executeParams(connection_,
        "DELETE FROM assignments WHERE task_id=$1 AND master_id=$2 AND status='ASSIGNED' RETURNING reserved_memory_bytes,reserved_cpu_cores,reserved_ram_bytes,reserved_gpu_client_id,reserved_gpu_device_id",
        {taskId, masterId});
    if (PQntuples(assignment.get()) == 0) return false;
    uint64_t memory = parseUnsigned(value(assignment.get(), 0, 0));
    uint64_t cpu = parseUnsigned(value(assignment.get(), 0, 1));
    uint64_t ram = parseUnsigned(value(assignment.get(), 0, 2));
    const auto gpuClient = value(assignment.get(), 0, 3);
    const auto gpuDevice = value(assignment.get(), 0, 4);
    executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0),
            reserved_cpu_cores=GREATEST(reserved_cpu_cores-$3::BIGINT,0),
            reserved_ram_bytes=GREATEST(reserved_ram_bytes-$4::BIGINT,0), updated_at=NOW()
        WHERE master_id=$1
    )SQL", {masterId, number(memory), number(cpu), number(ram)});
    executeParams(connection_, R"SQL(
        UPDATE gpu_reservations SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$4::BIGINT,0)
        WHERE master_id=$1 AND client_id=$2 AND device_id=$3
    )SQL", {masterId, gpuClient, gpuDevice, number(memory)});
    executeParams(connection_,
        "UPDATE subtasks SET status=1, updated_at=NOW() WHERE task_id=$1 AND status=2", {taskId});
    tx.commit();
    return true;
}

std::optional<CompletionOutcome> PostgresStore::completeTask(
    const gpu::lb::v1::ReportTaskCompletionRequest& r) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto assignment = executeParams(connection_, R"SQL(
        SELECT reserved_memory_bytes, status, reserved_cpu_cores, reserved_ram_bytes,
               reserved_gpu_client_id, reserved_gpu_device_id FROM assignments
        WHERE task_id=$1 AND master_id=$2 FOR UPDATE
    )SQL", {r.task_id(), r.master_id()});
    if (PQntuples(assignment.get()) == 0) return std::nullopt;
    if (value(assignment.get(), 0, 1) == "COMPLETED") {
        tx.commit();
        return CompletionOutcome{false, {}};
    }
    const auto assignmentStatus = value(assignment.get(), 0, 1);
    if (assignmentStatus != "ASSIGNED" && assignmentStatus != "ACCEPTED") return std::nullopt;
    if (r.status() != gpu::lb::v1::TASK_STATUS_COMPLETED &&
        r.status() != gpu::lb::v1::TASK_STATUS_FAILED) return std::nullopt;
    uint64_t memory = parseUnsigned(value(assignment.get(), 0, 0));
    uint32_t cpu = static_cast<uint32_t>(parseUnsigned(value(assignment.get(), 0, 2)));
    uint64_t ram = parseUnsigned(value(assignment.get(), 0, 3));
    const auto gpuClientId = value(assignment.get(), 0, 4);
    const auto gpuDeviceId = value(assignment.get(), 0, 5);

    executeParams(connection_,
        "UPDATE subtasks SET status=$2::INTEGER, updated_at=NOW() WHERE task_id=$1",
        {r.task_id(), std::to_string(static_cast<int>(r.status()))});
    executeParams(connection_, R"SQL(
        INSERT INTO task_results(task_id,master_id,task_status,result_uri,result_sha256,execution_time_ms)
        VALUES($1,$2,$3::INTEGER,$4,$5,$6::BIGINT)
        ON CONFLICT(task_id) DO UPDATE SET master_id=EXCLUDED.master_id,
            task_status=EXCLUDED.task_status,result_uri=EXCLUDED.result_uri,
            result_sha256=EXCLUDED.result_sha256,execution_time_ms=EXCLUDED.execution_time_ms,
            reported_at=NOW()
    )SQL", {r.task_id(), r.master_id(), std::to_string(static_cast<int>(r.status())),
        r.result_uri(), r.result_sha256(), number(r.execution_time_ms())});
    executeParams(connection_,
        "UPDATE assignments SET status='COMPLETED', completed_at=NOW() WHERE task_id=$1",
        {r.task_id()});
    executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0),
            reserved_cpu_cores=GREATEST(reserved_cpu_cores-$3::BIGINT,0),
            reserved_ram_bytes=GREATEST(reserved_ram_bytes-$4::BIGINT,0), updated_at=NOW()
        WHERE master_id=$1
    )SQL", {r.master_id(), number(memory), number(cpu), number(ram)});
    executeParams(connection_, R"SQL(
        UPDATE gpu_reservations SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$4::BIGINT,0)
        WHERE master_id=$1 AND client_id=$2 AND device_id=$3
    )SQL", {r.master_id(), gpuClientId, gpuDeviceId, number(memory)});
    tx.commit();
    ResourceReservation reservation{1, memory, cpu, ram};
    reservation.gpu_client_id = gpuClientId;
    reservation.gpu_device_id = gpuDeviceId;
    return CompletionOutcome{true, reservation};
}


std::optional<RecoveredAssignment> PostgresStore::rejectTask(
    const gpu::lb::v1::ReportTaskRejectionRequest& request) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto row = executeParams(connection_, R"SQL(
        SELECT a.reserved_memory_bytes,a.reserved_cpu_cores,a.reserved_ram_bytes,
               a.reserved_gpu_client_id,a.reserved_gpu_device_id,encode(s.task_data,'hex')
        FROM assignments a JOIN subtasks s ON s.task_id=a.task_id
        WHERE a.task_id=$1 AND a.master_id=$2 AND a.assignment_id=$3
          AND a.status IN ('ASSIGNED','ACCEPTED')
        FOR UPDATE OF a,s
    )SQL", {request.task_id(), request.master_id(), request.assignment_id()});
    if (PQntuples(row.get()) == 0) {
        auto duplicate = executeParams(connection_,
            "SELECT 1 FROM task_rejections WHERE task_id=$1 AND assignment_id=$2 AND master_id=$3",
            {request.task_id(), request.assignment_id(), request.master_id()});
        if (PQntuples(duplicate.get())) {
            tx.commit();
            RecoveredAssignment alreadyHandled;
            alreadyHandled.changed = false;
            return alreadyHandled;
        }
        return std::nullopt;
    }
    RecoveredAssignment recovered;
    recovered.master_id = request.master_id();
    recovered.reservation.slots = 1;
    recovered.reservation.gpu_memory_bytes = parseUnsigned(value(row.get(), 0, 0));
    recovered.reservation.cpu_cores = static_cast<uint32_t>(parseUnsigned(value(row.get(), 0, 1)));
    recovered.reservation.ram_bytes = parseUnsigned(value(row.get(), 0, 2));
    recovered.reservation.gpu_client_id = value(row.get(), 0, 3);
    recovered.reservation.gpu_device_id = value(row.get(), 0, 4);
    const auto hex = value(row.get(), 0, 5);
    std::string bytes;
    bytes.reserve(hex.size() / 2);
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        bytes.push_back(static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16)));
    if (!recovered.task.ParseFromString(bytes))
        throw std::runtime_error("invalid serialized subtask during rejection recovery");
    executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0),
            reserved_cpu_cores=GREATEST(reserved_cpu_cores-$3::BIGINT,0),
            reserved_ram_bytes=GREATEST(reserved_ram_bytes-$4::BIGINT,0),updated_at=NOW()
        WHERE master_id=$1
    )SQL", {request.master_id(), number(recovered.reservation.gpu_memory_bytes),
        number(recovered.reservation.cpu_cores), number(recovered.reservation.ram_bytes)});
    executeParams(connection_, R"SQL(
        UPDATE gpu_reservations SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$4::BIGINT,0)
        WHERE master_id=$1 AND client_id=$2 AND device_id=$3
    )SQL", {request.master_id(), recovered.reservation.gpu_client_id,
        recovered.reservation.gpu_device_id, number(recovered.reservation.gpu_memory_bytes)});
    executeParams(connection_, R"SQL(
        INSERT INTO task_rejections(task_id,assignment_id,master_id,reason)
        VALUES($1,$2,$3,$4) ON CONFLICT(task_id,assignment_id) DO NOTHING
    )SQL", {request.task_id(), request.assignment_id(), request.master_id(), request.reason()});
    executeParams(connection_, "UPDATE subtasks SET status=1,updated_at=NOW() WHERE task_id=$1",
                   {request.task_id()});
    executeParams(connection_, "DELETE FROM assignments WHERE task_id=$1", {request.task_id()});
    tx.commit();
    return recovered;
}

std::vector<RecoveredAssignment> PostgresStore::loadExpiredAssignments(uint64_t nowMs) {
    std::lock_guard lock(mutex_);
    auto rows = executeParams(connection_, R"SQL(
        SELECT a.task_id,a.master_id,a.assignment_id,m.endpoint,a.reserved_memory_bytes,
               a.reserved_cpu_cores,a.reserved_ram_bytes,a.reserved_gpu_client_id,
               a.reserved_gpu_device_id,encode(s.task_data,'hex')
        FROM assignments a
        JOIN subtasks s ON s.task_id=a.task_id
        JOIN masters m ON m.master_id=a.master_id
        WHERE a.status='ASSIGNED' AND a.lease_expiry_ms < $1::BIGINT
        ORDER BY a.assigned_at
    )SQL", {number(nowMs)});
    std::vector<RecoveredAssignment> candidates;
    for (int i = 0; i < PQntuples(rows.get()); ++i) {
        RecoveredAssignment item;
        item.master_id = value(rows.get(), i, 1);
        item.assignment_id = value(rows.get(), i, 2);
        item.master_endpoint = value(rows.get(), i, 3);
        item.reservation.slots = 1;
        item.reservation.gpu_memory_bytes = parseUnsigned(value(rows.get(), i, 4));
        item.reservation.cpu_cores = static_cast<uint32_t>(parseUnsigned(value(rows.get(), i, 5)));
        item.reservation.ram_bytes = parseUnsigned(value(rows.get(), i, 6));
        item.reservation.gpu_client_id = value(rows.get(), i, 7);
        item.reservation.gpu_device_id = value(rows.get(), i, 8);
        const auto hex = value(rows.get(), i, 9);
        std::string bytes;
        bytes.reserve(hex.size() / 2);
        for (size_t j = 0; j + 1 < hex.size(); j += 2)
            bytes.push_back(static_cast<char>(std::stoi(hex.substr(j, 2), nullptr, 16)));
        if (!item.task.ParseFromString(bytes))
            throw std::runtime_error("invalid serialized subtask during assignment reconciliation");
        candidates.push_back(std::move(item));
    }
    return candidates;
}

std::optional<RecoveredAssignment> PostgresStore::requeueExpiredAssignment(
    const RecoveredAssignment& candidate) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto row = executeParams(connection_, R"SQL(
        SELECT reserved_memory_bytes,reserved_cpu_cores,reserved_ram_bytes,
               reserved_gpu_client_id,reserved_gpu_device_id,encode(s.task_data,'hex')
        FROM assignments a JOIN subtasks s ON s.task_id=a.task_id
        WHERE a.task_id=$1 AND a.master_id=$2 AND a.assignment_id=$3
          AND a.status='ASSIGNED'
          AND a.lease_expiry_ms < (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
        FOR UPDATE OF a,s
    )SQL", {candidate.task.task_id(), candidate.master_id, candidate.assignment_id});
    if (PQntuples(row.get()) == 0) return std::nullopt;
    RecoveredAssignment recovered;
    recovered.master_id = candidate.master_id;
    recovered.assignment_id = candidate.assignment_id;
    recovered.reservation.slots = 1;
    recovered.reservation.gpu_memory_bytes = parseUnsigned(value(row.get(), 0, 0));
    recovered.reservation.cpu_cores = static_cast<uint32_t>(parseUnsigned(value(row.get(), 0, 1)));
    recovered.reservation.ram_bytes = parseUnsigned(value(row.get(), 0, 2));
    recovered.reservation.gpu_client_id = value(row.get(), 0, 3);
    recovered.reservation.gpu_device_id = value(row.get(), 0, 4);
    const auto hex = value(row.get(), 0, 5);
    std::string bytes;
    bytes.reserve(hex.size() / 2);
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        bytes.push_back(static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16)));
    if (!recovered.task.ParseFromString(bytes))
        throw std::runtime_error("invalid serialized subtask during expired assignment requeue");
    executeParams(connection_, R"SQL(
        UPDATE masters SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$2::BIGINT,0),
            reserved_cpu_cores=GREATEST(reserved_cpu_cores-$3::BIGINT,0),
            reserved_ram_bytes=GREATEST(reserved_ram_bytes-$4::BIGINT,0),updated_at=NOW()
        WHERE master_id=$1
    )SQL", {recovered.master_id, number(recovered.reservation.gpu_memory_bytes),
        number(recovered.reservation.cpu_cores), number(recovered.reservation.ram_bytes)});
    executeParams(connection_, R"SQL(
        UPDATE gpu_reservations SET reserved_slots=GREATEST(reserved_slots-1,0),
            reserved_memory_bytes=GREATEST(reserved_memory_bytes-$4::BIGINT,0)
        WHERE master_id=$1 AND client_id=$2 AND device_id=$3
    )SQL", {recovered.master_id, recovered.reservation.gpu_client_id,
        recovered.reservation.gpu_device_id, number(recovered.reservation.gpu_memory_bytes)});
    executeParams(connection_, R"SQL(
        INSERT INTO task_rejections(task_id,assignment_id,master_id,reason)
        VALUES($1,$2,$3,'assignment absent during lease reconciliation')
        ON CONFLICT(task_id,assignment_id) DO NOTHING
    )SQL", {candidate.task.task_id(), candidate.assignment_id, candidate.master_id});
    executeParams(connection_, "UPDATE subtasks SET status=1,updated_at=NOW() WHERE task_id=$1",
                   {candidate.task.task_id()});
    executeParams(connection_, "DELETE FROM assignments WHERE task_id=$1", {candidate.task.task_id()});
    tx.commit();
    return recovered;
}


bool PostgresStore::enqueueDispatchRetry(const DispatchRetryRecord& record, size_t maxPending) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto count = executeParams(connection_,
        "SELECT COUNT(*) FROM dispatch_retry_queue WHERE batch_id <> $1", {record.batch_id});
    if (parseUnsigned(value(count.get(), 0, 0)) >= maxPending) {
        executeParams(connection_, R"SQL(
            INSERT INTO dispatch_dead_letters(batch_id,master_id,endpoint,payload,retry_count,reason)
            VALUES($1,$2,$3,decode($4,'hex'),$5::INTEGER,'retry queue capacity exceeded')
            ON CONFLICT(batch_id) DO NOTHING
        )SQL", {record.batch_id, record.master_id, record.endpoint, toHex(record.payload),
                std::to_string(record.retry_count)});
        executeParams(connection_, "DELETE FROM dispatch_retry_queue WHERE batch_id=$1", {record.batch_id});
        tx.commit();
        return false;
    }
    executeParams(connection_, R"SQL(
        INSERT INTO dispatch_retry_queue(batch_id,master_id,endpoint,payload,retry_count,next_retry_ms)
        VALUES($1,$2,$3,decode($4,'hex'),$5::INTEGER,$6::BIGINT)
        ON CONFLICT(batch_id) DO UPDATE SET payload=EXCLUDED.payload,
            retry_count=EXCLUDED.retry_count,next_retry_ms=EXCLUDED.next_retry_ms,updated_at=NOW()
    )SQL", {record.batch_id, record.master_id, record.endpoint, toHex(record.payload),
            std::to_string(record.retry_count), number(record.next_retry_ms)});
    tx.commit();
    return true;
}

std::vector<DispatchRetryRecord> PostgresStore::loadDueDispatchRetries(uint64_t now, size_t limit) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        SELECT batch_id,master_id,endpoint,encode(payload,'hex'),retry_count,next_retry_ms
        FROM dispatch_retry_queue WHERE next_retry_ms <= $1::BIGINT
        ORDER BY next_retry_ms,created_at LIMIT $2::BIGINT FOR UPDATE SKIP LOCKED
    )SQL", {number(now), number(limit)});
    std::vector<DispatchRetryRecord> records;
    for (int row = 0; row < PQntuples(result.get()); ++row) {
        DispatchRetryRecord record;
        record.batch_id = value(result.get(), row, 0);
        record.master_id = value(result.get(), row, 1);
        record.endpoint = value(result.get(), row, 2);
        const auto hex = value(result.get(), row, 3);
        record.payload.reserve(hex.size() / 2);
        for (size_t i = 0; i + 1 < hex.size(); i += 2)
            record.payload.push_back(static_cast<char>(std::stoul(hex.substr(i, 2), nullptr, 16)));
        record.retry_count = static_cast<uint32_t>(parseUnsigned(value(result.get(), row, 4)));
        record.next_retry_ms = parseUnsigned(value(result.get(), row, 5));
        records.push_back(std::move(record));
    }
    for (const auto& record : records) {
        executeParams(connection_, "UPDATE dispatch_retry_queue SET next_retry_ms=$2::BIGINT,updated_at=NOW() WHERE batch_id=$1",
                      {record.batch_id, number(now + 30000)});
    }
    tx.commit();
    return records;
}

bool PostgresStore::deleteDispatchRetry(const std::string& batchId) {
    std::lock_guard lock(mutex_);
    auto result = executeParams(connection_, "DELETE FROM dispatch_retry_queue WHERE batch_id=$1", {batchId});
    return changedOne(result.get());
}

bool PostgresStore::deadLetterDispatchRetry(const std::string& batchId, const std::string& reason) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        INSERT INTO dispatch_dead_letters(batch_id,master_id,endpoint,payload,retry_count,reason)
        SELECT batch_id,master_id,endpoint,payload,retry_count,$2
        FROM dispatch_retry_queue WHERE batch_id=$1
        ON CONFLICT(batch_id) DO NOTHING
    )SQL", {batchId, reason});
    executeParams(connection_, "DELETE FROM dispatch_retry_queue WHERE batch_id=$1", {batchId});
    tx.commit();
    return PQcmdTuples(result.get()) == "1";
}


bool PostgresStore::deadLetterDispatchRetryRecord(const DispatchRetryRecord& record,
                                                   const std::string& reason) {
    std::lock_guard lock(mutex_);
    Transaction tx(connection_);
    auto result = executeParams(connection_, R"SQL(
        INSERT INTO dispatch_dead_letters(batch_id,master_id,endpoint,payload,retry_count,reason)
        VALUES($1,$2,$3,decode($4,'hex'),$5::INTEGER,$6)
        ON CONFLICT(batch_id) DO NOTHING
    )SQL", {record.batch_id, record.master_id, record.endpoint, toHex(record.payload),
            std::to_string(record.retry_count), reason});
    executeParams(connection_, "DELETE FROM dispatch_retry_queue WHERE batch_id=$1", {record.batch_id});
    tx.commit();
    return changedOne(result.get());
}


size_t PostgresStore::dispatchRetryQueueSize() {
    std::lock_guard lock(mutex_);
    auto result = execute(connection_, "SELECT COUNT(*) FROM dispatch_retry_queue");
    return static_cast<size_t>(parseUnsigned(value(result.get(), 0, 0)));
}
