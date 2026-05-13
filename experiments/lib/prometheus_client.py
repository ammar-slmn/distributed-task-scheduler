from __future__ import annotations

import csv
import math
from pathlib import Path

import requests

from experiments.lib.types import JsonObject, MetricsExport


INSTANT_QUERIES: dict[str, str] = {
    "tasks_submitted_total": "sum(tasks_submitted_total)",
    "tasks_completed_total": "sum(tasks_completed_total)",
    "worker_execution_attempts_total": "sum(worker_execution_attempts_total)",
    "worker_finalize_guard_miss_total": "sum(worker_finalize_guard_miss_total)",
    "worker_lease_acquire_miss_total": "sum(worker_lease_acquire_miss_total)",
    "tasks_retry_scheduled_total": "sum(tasks_retry_scheduled_total)",
    "tasks_dead_total": "sum(tasks_dead_total)",
    "tasks_dlq_published_total": "sum(tasks_dlq_published_total)",
    "reaper_recovered_total": "sum(reaper_recovered_total)",
    "scheduler_stale_dispatch_recovered_total": "sum(scheduler_stale_dispatch_recovered_total)",
    "tasks_queue_depth": "sum(tasks_queue_depth)",
    "tasks_running_count": "sum(tasks_running_count)",
    "task_end_to_end_latency_ms_count": "sum(task_end_to_end_latency_ms_count)",
    "task_end_to_end_latency_ms_sum": "sum(task_end_to_end_latency_ms_sum)",
    "worker_execution_duration_ms_count": "sum(worker_execution_duration_ms_count)",
    "worker_execution_duration_ms_sum": "sum(worker_execution_duration_ms_sum)",
    "reaper_recovery_latency_ms_count": "sum(reaper_recovery_latency_ms_count)",
    "reaper_recovery_latency_ms_sum": "sum(reaper_recovery_latency_ms_sum)",
}

RANGE_METRIC_NAMES = [
    "tasks_submitted_total",
    "tasks_completed_total",
    "tasks_queue_depth",
    "tasks_running_count",
    "tasks_retry_scheduled_total",
    "tasks_dead_total",
    "tasks_dlq_published_total",
    "reaper_recovered_total",
]
RANGE_QUERIES: dict[str, str] = {name: INSTANT_QUERIES[name] for name in RANGE_METRIC_NAMES}


class PrometheusClient:
    def __init__(self, base_url: str = "http://localhost:9090", timeout_seconds: int = 10):
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def ready(self) -> bool:
        try:
            response = requests.get(f"{self.base_url}/-/ready", timeout=self.timeout_seconds)
            return response.ok
        except requests.RequestException:
            return False

    def active_targets(self) -> list[JsonObject]:
        response = requests.get(f"{self.base_url}/api/v1/targets", params={"state": "active"}, timeout=self.timeout_seconds)
        response.raise_for_status()
        return response.json()["data"].get("activeTargets", [])

    def healthy_target_count(self, job_name: str) -> int:
        try:
            targets = self.active_targets()
        except requests.RequestException:
            return 0
        return sum(1 for target in targets if target.get("labels", {}).get("job") == job_name and target.get("health") == "up")

    def query(self, query: str) -> list[JsonObject]:
        response = requests.get(
            f"{self.base_url}/api/v1/query",
            params={"query": query},
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        return response.json()["data"]["result"]

    def query_range(self, query: str, start: float, end: float, step_seconds: int = 2) -> list[JsonObject]:
        response = requests.get(
            f"{self.base_url}/api/v1/query_range",
            params={"query": query, "start": start, "end": end, "step": step_seconds},
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        return response.json()["data"]["result"]

    def export_instant_metrics(self) -> MetricsExport:
        output: MetricsExport = {}
        for name, query in INSTANT_QUERIES.items():
            try:
                output[name] = {"query": query, "result": self.query(query)}
            except requests.RequestException as exception:
                output[name] = {"query": query, "error": str(exception)}
        return output

    def export_range_samples(self, path: Path, start: float, end: float) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=["metric_name", "timestamp", "value", "labels"])
            writer.writeheader()
            for name, query in RANGE_QUERIES.items():
                try:
                    results = self.query_range(query, start, end)
                except requests.RequestException as exception:
                    writer.writerow({"metric_name": name, "timestamp": "", "value": "", "labels": f"error={exception}"})
                    continue
                for series in results:
                    labels = {k: v for k, v in series.get("metric", {}).items() if k != "__name__"}
                    for timestamp, value in series.get("values", []):
                        writer.writerow({"metric_name": name, "timestamp": timestamp, "value": value, "labels": labels})


def metric_scalar(metrics: MetricsExport, name: str) -> float:
    entry = metrics.get(name, {})
    result = entry.get("result") or []
    if not result:
        return 0.0
    try:
        value = float(result[0]["value"][1])
        return value if math.isfinite(value) else 0.0
    except (KeyError, IndexError, TypeError, ValueError):
        return 0.0


def metric_average(metrics: MetricsExport, base_name: str) -> float | None:
    count = metric_scalar(metrics, f"{base_name}_count")
    if count <= 0:
        return None
    return round(metric_scalar(metrics, f"{base_name}_sum") / count, 3)
