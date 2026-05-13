from __future__ import annotations

import itertools
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from experiments.lib.api_client import ApiClient
from experiments.lib.types import ClientResponse, JsonObject, ScenarioConfig, TaskMixEntry


def expand_task_mix(task_mix: list[TaskMixEntry], task_count: int) -> list[TaskMixEntry]:
    total_ratio = sum(float(entry.get("ratio", 0)) for entry in task_mix)
    exact_counts = [(task_count * float(entry.get("ratio", 0)) / total_ratio) for entry in task_mix]
    counts = [int(value) for value in exact_counts]
    remainder = task_count - sum(counts)
    fractional_order = sorted(range(len(task_mix)), key=lambda index: exact_counts[index] - counts[index], reverse=True)
    for index in fractional_order[:remainder]:
        counts[index] += 1

    scheduled: list[tuple[float, int, TaskMixEntry]] = []
    for entry_index, (entry, count) in enumerate(zip(task_mix, counts)):
        for sequence in range(count):
            scheduled.append(((sequence + 0.5) / count, entry_index, entry))

    scheduled.sort(key=lambda item: (item[0], item[1]))
    expanded = [entry for _, _, entry in scheduled]
    if len(expanded) >= task_count:
        return expanded[:task_count]

    # Fallback for very small counts where integer rounding leaves an unexpected gap.
    weighted: list[TaskMixEntry] = []
    for entry in task_mix:
        ratio = float(entry.get("ratio", 0))
        weight = max(1, round(ratio * 100))
        weighted.extend([entry] * weight)

    cycle = itertools.cycle(weighted)
    expanded.extend(next(cycle) for _ in range(task_count - len(expanded)))
    return expanded


def submit_workload(api_client: ApiClient, scenario: ScenarioConfig, run_id: str) -> tuple[list[JsonObject], list[ClientResponse]]:
    task_count = int(scenario["task_count"])
    delay_seconds = 1.0 / float(scenario["submit_rate_per_second"])
    client_concurrency = min(task_count, int(scenario.get("client_concurrency", 16)))
    expanded_tasks = expand_task_mix(scenario["task_mix"], task_count)

    submissions: list[JsonObject] = []
    responses: list[ClientResponse] = []

    request_specs: list[JsonObject] = []
    for index, task in enumerate(expanded_tasks, start=1):
        task_type = task["task_type"]
        payload = dict(task.get("payload") or {})
        correlation_id = f"{run_id}:task:{index}"
        idempotency_key = f"{run_id}:task:{index}"
        scheduled_time = task.get("scheduled_time") or scenario.get("scheduled_time")

        submissions.append({
            "sequence": index,
            "correlation_id": correlation_id,
            "idempotency_key": idempotency_key,
            "task_type": task_type,
            "payload": payload,
            "scheduled_time": scheduled_time,
        })
        request_specs.append({
            "sequence": index,
            "task_type": task_type,
            "payload": payload,
            "correlation_id": correlation_id,
            "idempotency_key": idempotency_key,
            "scheduled_time": scheduled_time,
            "target_offset_seconds": (index - 1) * delay_seconds,
        })

    started_at = time.perf_counter()
    with ThreadPoolExecutor(max_workers=client_concurrency) as executor:
        futures = [executor.submit(submit_one, api_client, spec, started_at) for spec in request_specs]
        for future in as_completed(futures):
            responses.append(future.result())

    responses.sort(key=lambda row: int(row["sequence"]))
    return submissions, responses


def submit_one(api_client: ApiClient, spec: JsonObject, started_at: float) -> ClientResponse:
    target_time = started_at + float(spec["target_offset_seconds"])
    sleep_seconds = target_time - time.perf_counter()
    if sleep_seconds > 0:
        time.sleep(sleep_seconds)

    response = api_client.submit_task(
        spec["task_type"],
        spec["payload"],
        spec["correlation_id"],
        spec["idempotency_key"],
        spec["scheduled_time"],
    )
    response["sequence"] = spec["sequence"]
    return response
