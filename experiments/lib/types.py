from __future__ import annotations

from datetime import datetime
from typing import Protocol, TypeAlias, TypedDict


JsonValue: TypeAlias = None | bool | int | float | str | list["JsonValue"] | dict[str, "JsonValue"]
JsonObject: TypeAlias = dict[str, JsonValue]
MatrixRow: TypeAlias = dict[str, JsonValue]


class TaskMixEntry(TypedDict, total=False):
    task_type: str
    ratio: float
    payload: JsonObject
    scheduled_time: str


class FaultConfig(TypedDict, total=False):
    type: str
    after_running_tasks: int
    wait_timeout_seconds: int
    restore_worker_count_after_seconds: int


class ScenarioConfig(TypedDict, total=False):
    name: str
    mode: str
    task_count: int
    submit_rate_per_second: float
    client_concurrency: int
    worker_count: int
    timeout_seconds: int
    repeat: int
    task_mix: list[TaskMixEntry]
    failure: FaultConfig
    scenario_file: str
    lease_duration_seconds: int
    lease_renew_seconds: int
    reaper_interval_seconds: int
    dispatch_interval_seconds: int
    dispatch_timeout_seconds: int
    max_retries_default: int
    worker_max_handler_runtime_ms: int
    claim_batch_size: int
    retry_backoff_base_ms: int
    retry_backoff_multiplier: float
    retry_backoff_max_ms: int
    retry_backoff_jitter_enabled: bool
    kafka_producer_retries: int
    kafka_ready_topic_partitions: int
    kafka_events_topic_partitions: int
    kafka_dlq_topic_partitions: int
    kafka_topic_replication_factor: int
    kafka_worker_group_id: str
    kafka_max_poll_records: int
    kafka_max_poll_interval_ms: int
    kafka_auto_offset_reset: str


class ClientResponse(TypedDict, total=False):
    correlation_id: str
    task_type: str
    status_code: int | None
    ok: bool
    latency_ms: float
    task_id: int | str | None
    task_status: str | None
    response: JsonObject
    error: str
    sequence: int


class TaskRow(TypedDict, total=False):
    id: int
    task_type: str
    status: str
    attempts: int
    max_retries: int
    scheduled_time: datetime | None
    dispatched_at: datetime | None
    lease_owner: str | None
    lease_expires_at: datetime | None
    heartbeat_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime
    updated_at: datetime
    dead_reason: str | None
    last_error: str | None
    correlation_id: str | None


class EnrichedTaskRow(TaskRow, total=False):
    end_to_end_latency_ms: float | None
    queue_wait_ms: float | None
    execution_window_ms: float | None
    is_terminal: bool
    is_cancelled: bool
    is_duplicate_candidate: bool


class MetricExport(TypedDict, total=False):
    query: str
    result: list[JsonObject]
    error: str


MetricsExport: TypeAlias = dict[str, MetricExport]


class TaskFetcher(Protocol):
    def fetch_tasks(self, run_id: str) -> list[TaskRow]:
        ...
