# Experiment Harness

Python harness for repeatable RQ1-RQ3 experiments against the real Docker Compose stack.

The harness starts a clean stack, submits tasks through the API, applies configured worker-failure injection, exports authoritative task outcomes from Postgres, collects Prometheus metrics, and writes report-ready CSV/JSON/plot artifacts.

## Research Questions

### RQ1: Worker Failures And Lease Settings

Question: how do worker failures and lease settings affect duplicate execution and task latency?

Scenarios:

- `experiments/scenarios/full/rq1_worker_crash_short_lease.yaml`
- `experiments/scenarios/full/rq1_worker_crash_medium_lease.yaml`
- `experiments/scenarios/full/rq1_worker_crash_long_lease.yaml`

Method:

- Run `HYBRID_LEASED` mode.
- Submit long-running `sleep` tasks.
- Kill one worker after a task is running.
- Let the reaper recover expired work.
- Compare lease settings across repeated runs.

Key evidence:

- `succeeded_count`, `dead_count`, `success_rate`
- `duplicate_candidate_count`
- `reaper_recovered_count`
- `reaper_recovery_latency_avg_ms`
- `end_to_end_latency_p95_ms`
- queue-depth samples when debug artifacts are enabled

### RQ2: Retry And Backoff Under Poison Tasks

Question: how do retry and backoff strategies influence throughput, healthy-task delay, and dead-letter outcomes when poison tasks are introduced?

Scenarios:

- `experiments/scenarios/full/rq2_poison_backoff_exponential.yaml`
- `experiments/scenarios/full/rq2_poison_backoff_fixed_like.yaml`

Method:

- Run `HYBRID_LEASED` mode.
- Submit a mixed workload containing healthy tasks and `poison_fail` tasks.
- Compare exponential and fixed-like retry backoff settings.
- Measure whether poison tasks delay healthy task completion.

Key evidence:

- `succeeded_count`, `dead_count`, `dead_rate`
- `retry_count`
- `dead_reason_breakdown`
- `attempt_distribution`
- `workload_throughput_tasks_per_second`
- `end_to_end_latency_p95_ms`
- `queue_depth_by_run.csv`
- `dlq_count` as a DLQ publish counter

`dlq_count` is not a unique dead-task count. It counts DLQ publishes. In the worker replay path, an already-dead ready record can be republished to the DLQ before the Kafka record is acknowledged, so `dlq_count` can exceed Postgres `dead_count`. Use Postgres `dead_count` and `dead_reason_breakdown` as authoritative unique task-outcome evidence.

### RQ3: Kafka-Only Baseline Vs Hybrid Leased Coordination

Question: what trade-offs arise between a Kafka-only baseline and a database-leased hybrid model in correctness, recovery, and performance?

Scenarios:

- `experiments/scenarios/full/rq3_b2_normal.yaml`
- `experiments/scenarios/full/rq3_b2_crash.yaml`
- `experiments/scenarios/full/rq3_hybrid_normal.yaml`
- `experiments/scenarios/full/rq3_hybrid_crash.yaml`

Method:

- Compare `KAFKA_ONLY_B2` and `HYBRID_LEASED` modes.
- Run normal-load and worker-crash variants.
- Measure correctness, throughput, latency, queue depth, and recovery evidence.

Key evidence:

- `succeeded_count`, `dead_count`, `success_rate`
- `workload_throughput_tasks_per_second`
- `end_to_end_latency_p95_ms`
- `queue_depth_by_run.csv`
- `duplicate_candidate_count`
- `reaper_recovered_count`
- `worker_finalize_guard_miss_count`
- `worker_lease_acquire_miss_count`

## Setup

From the repository root:

```powershell
python -m venv experiments/.venv
.\experiments\.venv\Scripts\Activate.ps1
pip install -r experiments/requirements.txt
```

Run all harness commands from the repository root. `pyrightconfig.json` configures the repository root as the Python source path.

## Run Commands

Smoke scenario:

```powershell
& "experiments/.venv/Scripts/python.exe" experiments/run_experiment.py --scenario experiments/scenarios/smoke_happy_path.yaml
```

Smoke scenario with raw/debug artifacts:

```powershell
& "experiments/.venv/Scripts/python.exe" experiments/run_experiment.py --scenario experiments/scenarios/smoke_happy_path.yaml --debug-artifacts
```

Calibration matrix:

```powershell
& "experiments/.venv/Scripts/python.exe" experiments/run_matrix.py --scenario-dir experiments/scenarios/calibration --continue-on-failure
```

Full matrix with one repeat per scenario:

```powershell
& "experiments/.venv/Scripts/python.exe" experiments/run_matrix.py --scenario-dir experiments/scenarios/full --run-prefix full --continue-on-failure
```

Final three-repeat matrix with Prometheus range samples for queue-depth evidence:

```powershell
& "experiments/.venv/Scripts/python.exe" experiments/run_matrix.py --scenario-dir experiments/scenarios/full --run-prefix final-rq --matrix-id final-rq-<date> --repeat 3 --continue-on-failure --debug-artifacts
```

Manual analysis regeneration for an existing matrix folder:

```powershell
& "experiments/.venv/Scripts/python.exe" experiments/analysis/analyse_results.py --results experiments/results/final-rq-20260513
& "experiments/.venv/Scripts/python.exe" experiments/analysis/plot_results.py --analysis-dir experiments/results/final-rq-20260513/analysis
```

## Scenario Layout

- `experiments/scenarios/smoke_happy_path.yaml`: fast end-to-end harness sanity check.
- `experiments/scenarios/calibration/`: small RQ-aligned scenarios for validating the harness before expensive runs.
- `experiments/scenarios/full/`: full RQ matrix scenarios used for final evidence.

Scenario YAML controls:

- mode: `HYBRID_LEASED` or `KAFKA_ONLY_B2`
- task count and submit rate
- worker count
- task mix and payloads
- lease/reaper/dispatch settings
- retry/backoff settings
- Kafka topic partition settings
- worker-failure injection
- timeout

## Result Folder Layout

Matrix results are written under:

```text
experiments/results/<matrix_id>/
```

Folder structure:

```text
experiments/results/<matrix_id>/
  matrix_summary.csv
  matrix_summary.json
  runs/
    <run_id>/
      run.env
      run_metadata.json
      summary.json
      tasks_snapshot.csv
      prometheus_metrics.json
      prometheus_samples.csv
      submissions.csv
      client_responses.csv
      logs/
        compose.log
  analysis/
    *.csv
    plots/
      *.png
```

Generated result folders are ignored by Git. Do not commit experiment outputs unless explicitly required.

## Per-Run Artifacts

- `run.env`: generated env file passed into Docker Compose for that run.
- `run_metadata.json`: run ID, scenario, git hash, dirty flag, mode, configs, timestamps, Docker versions, timings, and failure field if present.
- `summary.json`: derived per-run metrics from Postgres and Prometheus.
- `tasks_snapshot.csv`: authoritative Postgres export of task rows for that run.
- `prometheus_metrics.json`: final instant Prometheus query export.
- `prometheus_samples.csv`: Prometheus range/time-series samples; written when `--debug-artifacts` is enabled or when a run fails.
- `submissions.csv`: generated workload rows submitted to the API.
- `client_responses.csv`: API response status, latency, task ID/status, and errors for submissions.
- `logs/compose.log`: Docker Compose logs for the run.

Successful non-debug runs keep the lean artifact set:

- `run.env`
- `run_metadata.json`
- `tasks_snapshot.csv`
- `summary.json`

Use `--debug-artifacts` when queue-depth time series, client responses, or logs are needed for every successful run.

## Matrix And Analysis Artifacts

- `matrix_summary.csv`: one row per run; primary spreadsheet for quick comparison.
- `matrix_summary.json`: structured matrix summary with run rows.
- `analysis/summary_combined.csv`: combined per-run summaries with derived analysis fields.
- `analysis/report_summary.csv`: grouped count/mean/std/min/max by `scenario` and `mode`.
- `analysis/latency_by_run.csv`: p50/p95/p99 latency and queue/execution-window latency fields by run.
- `analysis/status_breakdown.csv`: task status counts by run.
- `analysis/dead_reason_breakdown.csv`: dead reason counts by run.
- `analysis/attempt_distribution.csv`: attempt-count distribution by run.
- `analysis/recovery_metrics.csv`: recovery counts, recovery latency, guard misses, and lease-acquire misses.
- `analysis/queue_depth_by_run.csv`: sample count, max, p95, and mean queue depth per run from `prometheus_samples.csv`.
- `analysis/plots/*.png`: report-ready plots grouped by RQ.

Current queue-depth plots:

- `rq2_backoff_vs_p95_queue_depth.png`
- `rq3_scenario_vs_p95_queue_depth.png`

## Metric Semantics

- Postgres is authoritative for unique task outcomes, attempts, statuses, and latency percentiles derived from task timestamps.
- Prometheus is the collection layer for counters, gauges, and time-series behavior.
- `duplicate_candidate_count` counts task rows with `attempts > 1`.
- `retry_count` comes from `tasks_retry_scheduled_total`.
- `dlq_count` comes from `tasks_dlq_published_total` and counts publishes, not unique dead tasks.
- Queue-depth summaries are derived from `tasks_queue_depth` samples in `prometheus_samples.csv`.
- Task identifiers and correlation IDs stay in logs/Postgres, not metric labels.

## Current Final Evidence

The current final evidence folder is:

```text
experiments/results/final-rq-20260513/
```

It contains:

- 27 successful runs: 9 scenarios x 3 repeats.
- final matrix summaries.
- final analysis CSVs.
- RQ-specific plots.
- debug Prometheus samples for queue-depth evidence.

Use this folder for report tables and figures unless a newer final matrix supersedes it.

## Validation Checklist

For a final full matrix:

- `matrix_summary.csv` has 27 data rows.
- every row has `exit_code=0`.
- RQ1 rows have `task_count=100`, `terminal_count=100`, `succeeded_count=100`, `dead_count=0`.
- RQ2 rows have `task_count=200`, `terminal_count=200`, `succeeded_count=160`, `dead_count=40`, `retry_count=80`.
- RQ3 rows have `task_count=500`, `terminal_count=500`, `succeeded_count=500`, `dead_count=0`.
- with `--debug-artifacts`, all 27 run folders contain `prometheus_samples.csv`.
- `analysis/queue_depth_by_run.csv` has 27 data rows when debug artifacts were collected.

Quick validation commands:

```powershell
& "experiments/.venv/Scripts/python.exe" -m unittest discover experiments
& "experiments/.venv/Scripts/python.exe" -m compileall experiments/run_experiment.py experiments/run_matrix.py experiments/lib experiments/analysis
```
