from __future__ import annotations

import time
from typing import Callable

from experiments.lib.api_client import ApiClient
from experiments.lib.docker_ops import DockerOps
from experiments.lib.postgres_client import PostgresClient
from experiments.lib.prometheus_client import PrometheusClient


class WaitTimeoutError(TimeoutError):
    pass


def wait_until(description: str, predicate: Callable[[], bool], timeout_seconds: int, interval_seconds: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval_seconds)
    raise WaitTimeoutError(f"Timed out waiting for {description}")


def wait_for_services(api_client: ApiClient, prometheus_client: PrometheusClient, timeout_seconds: int = 240) -> None:
    wait_until("API readiness", api_client.readiness, timeout_seconds)
    wait_until("Prometheus readiness", prometheus_client.ready, timeout_seconds)


def wait_for_compose_health(docker_ops: DockerOps, expected_counts: dict[str, int], timeout_seconds: int = 300) -> None:
    def healthy() -> bool:
        for service, expected_count in expected_counts.items():
            statuses = docker_ops.service_health_statuses(service)
            if len(statuses) < expected_count:
                return False
            if any(status != "healthy" for status in statuses):
                return False
        return True

    wait_until("Compose service health", healthy, timeout_seconds, interval_seconds=2.0)


def wait_for_prometheus_targets(prometheus_client: PrometheusClient, expected_worker_count: int, timeout_seconds: int = 180) -> None:
    wait_until("Prometheus API target", lambda: prometheus_client.healthy_target_count("api") >= 1, timeout_seconds)
    wait_until("Prometheus scheduler target", lambda: prometheus_client.healthy_target_count("scheduler") >= 1, timeout_seconds)
    wait_until("Prometheus worker targets", lambda: prometheus_client.healthy_target_count("worker") >= expected_worker_count, timeout_seconds)


def wait_for_running_task(postgres_client: PostgresClient, run_id: str, minimum_running: int, timeout_seconds: int) -> None:
    wait_until(
        f"at least {minimum_running} RUNNING task(s)",
        lambda: postgres_client.count_running(run_id) >= minimum_running,
        timeout_seconds,
        interval_seconds=1.0,
    )


def wait_for_terminal_tasks(postgres_client: PostgresClient, run_id: str, expected_count: int, timeout_seconds: int) -> dict[str, int]:
    deadline = time.monotonic() + timeout_seconds
    polls = 0
    last_counts: dict[str, int] = {}
    while time.monotonic() < deadline:
        polls += 1
        counts = postgres_client.task_status_counts(run_id)
        last_counts = {key: int(value or 0) for key, value in counts.items()}
        if last_counts.get("terminal_count", 0) >= expected_count:
            last_counts["polls"] = polls
            return last_counts
        time.sleep(1.0)
    raise WaitTimeoutError(f"Timed out waiting for {expected_count} terminal task(s); last_counts={last_counts}")
