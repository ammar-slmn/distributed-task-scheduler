from __future__ import annotations

import time

from experiments.lib.docker_ops import DockerOps
from experiments.lib.postgres_client import PostgresClient
from experiments.lib.types import FAULT_TYPE_KILL_ONE_WORKER, FaultConfig
from experiments.lib.waiters import wait_for_running_task


class FaultInjectionError(RuntimeError):
    pass


def apply_fault_if_configured(
    fault: FaultConfig | None,
    docker_ops: DockerOps,
    postgres_client: PostgresClient,
    run_id: str,
    configured_worker_count: int,
) -> None:
    if not fault:
        return

    fault_type = fault.get("type")
    if fault_type != FAULT_TYPE_KILL_ONE_WORKER:
        raise FaultInjectionError(f"Unsupported fault type: {fault_type}")

    minimum_running = int(fault.get("after_running_tasks", 1))
    wait_timeout = int(fault.get("wait_timeout_seconds", 120))
    wait_for_running_task(postgres_client, run_id, minimum_running, wait_timeout)

    worker_ids = docker_ops.service_container_ids("worker")
    if not worker_ids:
        raise FaultInjectionError("No worker containers were available to kill")

    docker_ops.kill_container(worker_ids[0])
    restore_after_seconds = int(fault.get("restore_worker_count_after_seconds", 3))
    if restore_after_seconds > 0:
        time.sleep(restore_after_seconds)
    docker_ops.scale_workers(configured_worker_count)
