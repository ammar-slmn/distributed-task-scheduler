# Distributed Task Scheduler

Fault-tolerant distributed task scheduler used to evaluate task execution under worker failures, retries, poison tasks, and two coordination modes.

The system uses Postgres as the authoritative task state store, Kafka as transport/audit, and guarded database writes to make at-least-once execution safe against duplicate terminal updates.

## Architecture

- `api`: accepts task submissions, task queries, and cancellation requests.
- `scheduler`: claims due tasks, publishes ready messages, and runs recovery/reaper passes.
- `worker`: consumes ready messages, executes task handlers, persists outcomes, schedules retries, and publishes DLQ messages.
- `common`: shared task states, event types, Kafka message contracts, config types, retry policy, and utility code.
- `infra`: Flyway migrations, SQL query files, and Prometheus config.
- `experiments`: Python harness for repeatable RQ1-RQ3 evaluation.

Core infrastructure:

- Postgres: source of truth for task status, attempts, leases, result, errors, and timestamps.
- Kafka: transport for ready work, lifecycle events, and DLQ records.
- Prometheus: metrics collection for throughput, latency, queue depth, retry/dead/DLQ counters, and recovery behavior.

Kafka topics:

- `tasks.v1.ready`: ready task messages consumed by workers.
- `tasks.v1.events`: lifecycle/audit events.
- `tasks.v1.dlq`: terminal failure records.

## Execution Modes

The mode is selected with `MODE` in `.env`.

### `HYBRID_LEASED`

- Worker consumes a ready Kafka message, then must acquire a Postgres lease before execution.
- Successful lease acquire increments `attempts`, sets `RUNNING`, records lease owner/expiry, and clears `dispatched_at`.
- Worker renews the lease while executing.
- Worker finalises success/failure with guarded DB updates.
- Scheduler reaper recovers expired leases, stale dispatches, and orphan exhausted tasks.
- Trade-off: stronger explicit recovery/correctness evidence with more DB coordination overhead.

### `KAFKA_ONLY_B2`

- Worker executes immediately after consuming a ready Kafka message.
- Lease acquire and renewal are disabled.
- Postgres still remains authoritative: worker persists guarded outcomes before committing Kafka offsets.
- Retries are scheduled in Postgres and later redispatched by the scheduler.
- Trade-off: simpler/faster runtime path with less lease-based recovery machinery.

## Task Lifecycle

Normal path:

```text
POST /tasks -> Postgres row -> ready dispatch -> worker execute -> guarded finalise -> Kafka offset commit
```

Failure path:

```text
worker failure -> RETRYING with backoff -> redispatch when due -> DEAD + DLQ when retry budget is exhausted
```

Important guarantees:

- Execution is at-least-once.
- Duplicate execution is possible under faults/redelivery.
- Duplicate terminal writes are prevented by guarded DB finalise/update rules.
- Kafka offsets are committed only after the allowed authoritative persistence point.
- Terminal failures persist `DEAD` in Postgres and publish to DLQ.

## Task Types

- `sleep`: sleeps for `payload.durationMs`.
- `cpu_burn`: burns CPU for `payload.durationMs`.
- `poison_fail`: always fails; used to test retry and DLQ behavior.

## Requirements

- Docker Desktop
- Java 21
- Maven
- PowerShell 5.1+
- Python 3.11+ only for the experiment harness

## Local Setup

From the repository root:

```powershell
Copy-Item .env.example .env
mvn clean test
docker compose up --build -d
```

Stop and remove runtime volumes:

```powershell
docker compose down -v --remove-orphans
```

Validate Compose config:

```powershell
docker compose config --quiet
```

Useful scripts:

```powershell
./scripts/up.ps1
./scripts/down.ps1
./scripts/reset.ps1
./scripts/logs.ps1
./scripts/scale-workers.ps1 2
```

## Local URLs

These are available while the Compose stack is running:

- API: `http://localhost:8080`
- Prometheus: `http://localhost:9090`
- Kafka UI: `http://localhost:8083`
- pgAdmin: `http://localhost:5050`
- Postgres host port: `localhost:5433`
- pgAdmin login from `.env.example`: `admin@local.dev` / `admin`

## API Examples

Submit an immediate `sleep` task:

```powershell
$body = @{
  taskType = "sleep"
  payload = @{ durationMs = 1000 }
  idempotencyKey = "demo-sleep-1"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri "http://localhost:8080/tasks" -ContentType "application/json" -Body $body -Headers @{ "X-Correlation-Id" = "demo-run-1" }
```

Query a task:

```powershell
Invoke-RestMethod -Method Get -Uri "http://localhost:8080/tasks/1"
```

Cancel a task:

```powershell
Invoke-RestMethod -Method Delete -Uri "http://localhost:8080/tasks/1"
```

## Configuration

`.env` controls local runtime settings:

- `MODE`: `HYBRID_LEASED` or `KAFKA_ONLY_B2`.
- Lease/reaper settings: `LEASE_DURATION_SECONDS`, `LEASE_RENEW_SECONDS`, `REAPER_INTERVAL_SECONDS`.
- Dispatch settings: `DISPATCH_INTERVAL_SECONDS`, `DISPATCH_TIMEOUT_SECONDS`, `CLAIM_BATCH_SIZE`.
- Retry settings: `MAX_RETRIES_DEFAULT`, `RETRY_BACKOFF_BASE_MS`, `RETRY_BACKOFF_MULTIPLIER`, `RETRY_BACKOFF_MAX_MS`.
- Kafka settings: topic partitions, worker group, producer retries, max poll settings.
- Local UI ports: `KAFKA_UI_PORT`, `PGADMIN_PORT`.

Compose injects `.env` into containers and overrides container-network addresses such as `DB_HOST`, `DB_PORT`, and `KAFKA_BOOTSTRAP_SERVERS`.

## Observability

Service metrics are exposed through Actuator Prometheus endpoints and scraped by Prometheus:

- API: `/actuator/prometheus` on port `8080`.
- Scheduler: `/actuator/prometheus` on port `8081`.
- Worker: `/actuator/prometheus` on port `8082` inside the Docker network.

Metrics support:

- submitted/completed task counts
- end-to-end latency
- queue depth and running count
- worker execution attempts/duration
- retry/dead/DLQ counters
- finalise guard misses and lease acquire misses
- recovery counts and recovery latency

Task-level evidence comes from Postgres snapshots and structured logs, not high-cardinality metric labels.

## Experiments

The experiment harness lives in `experiments/` and is documented in `experiments/README.md`.

Current final evidence folder:

```text
experiments/results/final-rq-20260513/
```

Generated result folders are ignored by Git. Archive the final result folder separately if it needs to be submitted or preserved outside the working tree.

## Verification

Core verification:

```powershell
mvn clean test
docker compose config --quiet
```

Experiment harness verification:

```powershell
& "experiments/.venv/Scripts/python.exe" -m unittest discover experiments
& "experiments/.venv/Scripts/python.exe" -m compileall experiments/run_experiment.py experiments/run_matrix.py experiments/lib experiments/analysis
```
