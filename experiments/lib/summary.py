from __future__ import annotations

from collections import Counter
from datetime import datetime

from experiments.lib.prometheus_client import metric_average, metric_scalar
from experiments.lib.types import (
    DEAD_REASON_CANCELLED,
    EnrichedTaskRow,
    JsonObject,
    JsonValue,
    MetricsExport,
    ScenarioConfig,
    TASK_STATUS_DEAD,
    TASK_STATUS_SUCCEEDED,
    TERMINAL_TASK_STATUSES,
    TaskRow,
)


def parse_datetime(value: JsonValue | datetime) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def milliseconds_between(start: JsonValue | datetime, end: JsonValue | datetime) -> float | None:
    start_dt = parse_datetime(start)
    end_dt = parse_datetime(end)
    if start_dt is None or end_dt is None:
        return None
    return (end_dt - start_dt).total_seconds() * 1000


def percentile(values: list[float], percentile_value: int) -> float | None:
    clean_values = sorted(value for value in values if value is not None)
    if not clean_values:
        return None
    if len(clean_values) == 1:
        return round(clean_values[0], 3)
    position = (len(clean_values) - 1) * (percentile_value / 100)
    lower = int(position)
    upper = min(lower + 1, len(clean_values) - 1)
    weight = position - lower
    value = clean_values[lower] * (1 - weight) + clean_values[upper] * weight
    return round(value, 3)


def enrich_task_rows(tasks: list[TaskRow]) -> list[EnrichedTaskRow]:
    enriched: list[EnrichedTaskRow] = []
    for task in tasks:
        row = dict(task)
        row["end_to_end_latency_ms"] = milliseconds_between(row.get("created_at"), row.get("finished_at"))
        row["queue_wait_ms"] = milliseconds_between(row.get("created_at"), row.get("started_at"))
        row["execution_window_ms"] = milliseconds_between(row.get("started_at"), row.get("finished_at"))
        row["is_terminal"] = row.get("status") in TERMINAL_TASK_STATUSES
        row["is_cancelled"] = row.get("status") == TASK_STATUS_DEAD and row.get("dead_reason") == DEAD_REASON_CANCELLED
        row["is_duplicate_candidate"] = int(row.get("attempts") or 0) > 1
        enriched.append(row)
    return enriched


def build_summary(
    run_id: str,
    scenario: ScenarioConfig,
    tasks: list[TaskRow],
    prometheus_metrics: MetricsExport,
    run_duration_seconds: float,
) -> JsonObject:
    enriched = enrich_task_rows(tasks)
    status_counts = Counter(str(task.get("status")) for task in enriched)
    dead_reason_counts = Counter(str(task.get("dead_reason")) for task in enriched if task.get("dead_reason"))
    attempt_counts = Counter(str(task.get("attempts")) for task in enriched)

    terminal_count = sum(1 for task in enriched if task.get("is_terminal"))
    succeeded_count = status_counts.get(TASK_STATUS_SUCCEEDED, 0)
    dead_count = status_counts.get(TASK_STATUS_DEAD, 0)
    cancelled_count = sum(1 for task in enriched if task.get("is_cancelled"))
    task_count = int(scenario["task_count"])
    postgres_attempt_total = sum(int(task.get("attempts") or 0) for task in enriched)
    prometheus_worker_attempts = int(metric_scalar(prometheus_metrics, "worker_execution_attempts_total"))

    end_to_end = [task["end_to_end_latency_ms"] for task in enriched if task.get("end_to_end_latency_ms") is not None]
    queue_wait = [task["queue_wait_ms"] for task in enriched if task.get("queue_wait_ms") is not None]
    execution_window = [task["execution_window_ms"] for task in enriched if task.get("execution_window_ms") is not None]
    created_times = [parse_datetime(task.get("created_at")) for task in enriched]
    finished_times = [parse_datetime(task.get("finished_at")) for task in enriched if task.get("finished_at")]
    created_times = [value for value in created_times if value is not None]
    finished_times = [value for value in finished_times if value is not None]
    workload_duration_seconds = None
    if created_times and finished_times:
        workload_duration_seconds = max(0.001, (max(finished_times) - min(created_times)).total_seconds())

    return {
        "run_id": run_id,
        "scenario": scenario["name"],
        "mode": scenario["mode"],
        "worker_count": int(scenario["worker_count"]),
        "task_count": task_count,
        "terminal_count": terminal_count,
        "succeeded_count": succeeded_count,
        "dead_count": dead_count,
        "cancelled_count": cancelled_count,
        "success_rate": round(succeeded_count / task_count, 6) if task_count else 0,
        "dead_rate": round(dead_count / task_count, 6) if task_count else 0,
        "run_duration_seconds": round(run_duration_seconds, 3),
        "throughput_tasks_per_second": round(terminal_count / run_duration_seconds, 6) if run_duration_seconds > 0 else 0,
        "workload_duration_seconds": round(workload_duration_seconds, 3) if workload_duration_seconds is not None else None,
        "workload_throughput_tasks_per_second": round(terminal_count / workload_duration_seconds, 6) if workload_duration_seconds else None,
        "end_to_end_latency_p50_ms": percentile(end_to_end, 50),
        "end_to_end_latency_p95_ms": percentile(end_to_end, 95),
        "end_to_end_latency_p99_ms": percentile(end_to_end, 99),
        "queue_wait_p50_ms": percentile(queue_wait, 50),
        "queue_wait_p95_ms": percentile(queue_wait, 95),
        "queue_wait_p99_ms": percentile(queue_wait, 99),
        "execution_window_p50_ms": percentile(execution_window, 50),
        "execution_window_p95_ms": percentile(execution_window, 95),
        "execution_window_p99_ms": percentile(execution_window, 99),
        "duplicate_candidate_count": sum(1 for task in enriched if task.get("is_duplicate_candidate")),
        "max_attempts": max((int(task.get("attempts") or 0) for task in enriched), default=0),
        "postgres_attempt_total": postgres_attempt_total,
        "retry_count": int(metric_scalar(prometheus_metrics, "tasks_retry_scheduled_total")),
        "dead_reason_breakdown": dict(dead_reason_counts),
        "attempt_distribution": dict(attempt_counts),
        "dlq_count": int(metric_scalar(prometheus_metrics, "tasks_dlq_published_total")),
        "reaper_recovered_count": int(metric_scalar(prometheus_metrics, "reaper_recovered_total")),
        "scheduler_stale_dispatch_recovered_count": int(metric_scalar(prometheus_metrics, "scheduler_stale_dispatch_recovered_total")),
        "reaper_recovery_latency_avg_ms": metric_average(prometheus_metrics, "reaper_recovery_latency_ms"),
        "worker_finalize_guard_miss_count": int(metric_scalar(prometheus_metrics, "worker_finalize_guard_miss_total")),
        "worker_lease_acquire_miss_count": int(metric_scalar(prometheus_metrics, "worker_lease_acquire_miss_total")),
        "prometheus_worker_execution_attempts_count": prometheus_worker_attempts,
        "worker_execution_attempts_count": max(prometheus_worker_attempts, postgres_attempt_total),
        "worker_execution_duration_avg_ms": metric_average(prometheus_metrics, "worker_execution_duration_ms"),
    }
