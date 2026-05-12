from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml


DEFAULT_CONFIG: dict[str, Any] = {
    "mode": "HYBRID_LEASED",
    "task_count": 50,
    "submit_rate_per_second": 10,
    "client_concurrency": 16,
    "worker_count": 1,
    "timeout_seconds": 180,
    "repeat": 1,
    "task_mix": [
        {"task_type": "sleep", "ratio": 1.0, "payload": {"durationMs": 100}}
    ],
    "lease_duration_seconds": 30,
    "lease_renew_seconds": 10,
    "reaper_interval_seconds": 10,
    "dispatch_interval_seconds": 5,
    "dispatch_timeout_seconds": 60,
    "max_retries_default": 5,
    "worker_max_handler_runtime_ms": 240000,
    "claim_batch_size": 100,
    "retry_backoff_base_ms": 1000,
    "retry_backoff_multiplier": 2.0,
    "retry_backoff_max_ms": 60000,
    "retry_backoff_jitter_enabled": False,
    "kafka_producer_retries": 3,
    "kafka_ready_topic_partitions": 3,
    "kafka_events_topic_partitions": 3,
    "kafka_dlq_topic_partitions": 3,
    "kafka_topic_replication_factor": 1,
    "kafka_worker_group_id": "dts-worker",
    "kafka_max_poll_records": 1,
    "kafka_max_poll_interval_ms": 300000,
    "kafka_auto_offset_reset": "earliest",
}


class ScenarioError(ValueError):
    pass


def load_scenario(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        loaded = yaml.safe_load(handle) or {}

    if not isinstance(loaded, dict):
        raise ScenarioError(f"Scenario {path} must contain a YAML mapping")

    scenario = deepcopy(DEFAULT_CONFIG)
    scenario.update(loaded)
    scenario["scenario_file"] = str(path)
    validate_scenario(scenario)
    return scenario


def validate_scenario(scenario: dict[str, Any]) -> None:
    required = ["name", "mode", "task_count", "submit_rate_per_second", "worker_count", "timeout_seconds", "task_mix"]
    missing = [field for field in required if field not in scenario]
    if missing:
        raise ScenarioError(f"Scenario is missing required fields: {', '.join(missing)}")

    if scenario["mode"] not in {"HYBRID_LEASED", "KAFKA_ONLY_B2"}:
        raise ScenarioError("mode must be HYBRID_LEASED or KAFKA_ONLY_B2")

    if int(scenario["task_count"]) <= 0:
        raise ScenarioError("task_count must be positive")

    if float(scenario["submit_rate_per_second"]) <= 0:
        raise ScenarioError("submit_rate_per_second must be positive")

    if int(scenario["client_concurrency"]) <= 0:
        raise ScenarioError("client_concurrency must be positive")

    if int(scenario["worker_count"]) <= 0:
        raise ScenarioError("worker_count must be positive")

    if int(scenario["timeout_seconds"]) <= 0:
        raise ScenarioError("timeout_seconds must be positive")

    task_mix = scenario["task_mix"]
    if not isinstance(task_mix, list) or not task_mix:
        raise ScenarioError("task_mix must be a non-empty list")

    total_ratio = 0.0
    for entry in task_mix:
        if not isinstance(entry, dict):
            raise ScenarioError("each task_mix entry must be a mapping")
        if entry.get("task_type") not in {"sleep", "cpu_burn", "poison_fail"}:
            raise ScenarioError("task_mix task_type must be sleep, cpu_burn, or poison_fail")
        ratio = float(entry.get("ratio", 0))
        if ratio <= 0:
            raise ScenarioError("task_mix ratios must be positive")
        total_ratio += ratio

    if total_ratio <= 0:
        raise ScenarioError("task_mix ratios must add to a positive value")


def scenario_env(scenario: dict[str, Any], run_id: str, env_file_path: Path) -> dict[str, str]:
    return {
        "DTS_ENV_FILE": env_file_path.as_posix(),
        "DB_HOST": "localhost",
        "DB_PORT": "5433",
        "DB_NAME": "tasks",
        "DB_USER": "tasks",
        "DB_PASSWORD": "tasks",
        "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092",
        "MODE": str(scenario["mode"]),
        "LEASE_DURATION_SECONDS": str(scenario["lease_duration_seconds"]),
        "LEASE_RENEW_SECONDS": str(scenario["lease_renew_seconds"]),
        "REAPER_INTERVAL_SECONDS": str(scenario["reaper_interval_seconds"]),
        "DISPATCH_INTERVAL_SECONDS": str(scenario["dispatch_interval_seconds"]),
        "DISPATCH_TIMEOUT_SECONDS": str(scenario["dispatch_timeout_seconds"]),
        "MAX_RETRIES_DEFAULT": str(scenario["max_retries_default"]),
        "WORKER_MAX_HANDLER_RUNTIME_MS": str(scenario["worker_max_handler_runtime_ms"]),
        "CLAIM_BATCH_SIZE": str(scenario["claim_batch_size"]),
        "RETRY_BACKOFF_BASE_MS": str(scenario["retry_backoff_base_ms"]),
        "RETRY_BACKOFF_MULTIPLIER": str(scenario["retry_backoff_multiplier"]),
        "RETRY_BACKOFF_MAX_MS": str(scenario["retry_backoff_max_ms"]),
        "RETRY_BACKOFF_JITTER_ENABLED": str(scenario["retry_backoff_jitter_enabled"]).lower(),
        "EXPERIMENT_RUN_ID": run_id,
        "TAG_EXPERIMENT_RUN_ID": "false",
        "KAFKA_PRODUCER_RETRIES": str(scenario["kafka_producer_retries"]),
        "KAFKA_READY_TOPIC_PARTITIONS": str(scenario["kafka_ready_topic_partitions"]),
        "KAFKA_EVENTS_TOPIC_PARTITIONS": str(scenario["kafka_events_topic_partitions"]),
        "KAFKA_DLQ_TOPIC_PARTITIONS": str(scenario["kafka_dlq_topic_partitions"]),
        "KAFKA_TOPIC_REPLICATION_FACTOR": str(scenario["kafka_topic_replication_factor"]),
        "KAFKA_WORKER_GROUP_ID": str(scenario["kafka_worker_group_id"]),
        "KAFKA_MAX_POLL_RECORDS": str(scenario["kafka_max_poll_records"]),
        "KAFKA_MAX_POLL_INTERVAL_MS": str(scenario["kafka_max_poll_interval_ms"]),
        "KAFKA_AUTO_OFFSET_RESET": str(scenario["kafka_auto_offset_reset"]),
        "KAFKA_UI_PORT": "8083",
        "PGADMIN_PORT": "5050",
        "PGADMIN_DEFAULT_EMAIL": "admin@local.dev",
        "PGADMIN_DEFAULT_PASSWORD": "admin",
    }
