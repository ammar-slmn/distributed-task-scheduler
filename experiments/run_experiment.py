from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from experiments.lib.api_client import ApiClient
from experiments.lib.docker_ops import DockerOps, docker_compose_version, docker_version
from experiments.lib.fault_injector import apply_fault_if_configured
from experiments.lib.postgres_client import PostgresClient
from experiments.lib.prometheus_client import PrometheusClient
from experiments.lib.result_writer import (
    ensure_run_dir,
    write_csv,
    write_env_file,
    write_json,
)
from experiments.lib.run_ids import default_run_id
from experiments.lib.scenario_loader import load_scenario, scenario_env
from experiments.lib.summary import build_summary, enrich_task_rows
from experiments.lib.types import ClientResponse, MetricsExport, ScenarioConfig, TaskFetcher, TaskRow
from experiments.lib.waiters import (
    wait_for_compose_health,
    wait_for_prometheus_targets,
    wait_for_services,
    wait_for_terminal_tasks,
)
from experiments.lib.workload import submit_workload


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def git_value(*args: str) -> str:
    import subprocess

    result = subprocess.run(
        ["git", *args],
        cwd=REPO_ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    return (result.stdout or result.stderr).strip()


def git_dirty() -> bool:
    import subprocess

    result = subprocess.run(
        ["git", "status", "--short"],
        cwd=REPO_ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    return bool((result.stdout or "").strip())


def base_metadata(
    run_id: str,
    scenario: ScenarioConfig,
    env_values: dict[str, str],
    started_at: datetime,
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "scenario": scenario["name"],
        "scenario_file": scenario.get("scenario_file"),
        "timestamp": started_at.isoformat(),
        "git_commit": git_value("rev-parse", "HEAD"),
        "git_dirty": git_dirty(),
        "mode": scenario["mode"],
        "worker_count": int(scenario["worker_count"]),
        "task_count": int(scenario["task_count"]),
        "client_concurrency": int(scenario["client_concurrency"]),
        "task_mix": scenario["task_mix"],
        "lease_settings": {
            "lease_duration_seconds": int(scenario["lease_duration_seconds"]),
            "lease_renew_seconds": int(scenario["lease_renew_seconds"]),
            "reaper_interval_seconds": int(scenario["reaper_interval_seconds"]),
            "dispatch_timeout_seconds": int(scenario["dispatch_timeout_seconds"]),
        },
        "retry_settings": {
            "max_retries_default": int(scenario["max_retries_default"]),
            "retry_backoff_base_ms": int(scenario["retry_backoff_base_ms"]),
            "retry_backoff_multiplier": float(scenario["retry_backoff_multiplier"]),
            "retry_backoff_max_ms": int(scenario["retry_backoff_max_ms"]),
            "retry_backoff_jitter_enabled": bool(
                scenario["retry_backoff_jitter_enabled"]
            ),
        },
        "kafka_topic_settings": {
            "ready_topic_partitions": int(scenario["kafka_ready_topic_partitions"]),
            "events_topic_partitions": int(scenario["kafka_events_topic_partitions"]),
            "dlq_topic_partitions": int(scenario["kafka_dlq_topic_partitions"]),
        },
        "failure": scenario.get("failure"),
        "docker_version": docker_version(REPO_ROOT),
        "docker_compose_version": docker_compose_version(REPO_ROOT),
        "env": env_values,
    }


def run_scenario(
    scenario_path: Path,
    run_id_arg: str | None = None,
    keep_running: bool = False,
    results_root: Path | None = None,
    debug_artifacts: bool = False,
) -> int:
    scenario = load_scenario(scenario_path)
    run_id = run_id_arg or default_run_id(scenario["name"])
    results_root = results_root or REPO_ROOT / "experiments" / "results"
    run_dir = ensure_run_dir(results_root, run_id)
    env_file = run_dir / "run.env"
    env_values = scenario_env(scenario, run_id, env_file.relative_to(REPO_ROOT))
    write_env_file(env_file, env_values)

    metadata = base_metadata(run_id, scenario, env_values, utc_now())
    write_json(run_dir / "run_metadata.json", metadata)

    docker_ops = DockerOps(REPO_ROOT, env_file)
    api_client = ApiClient()
    prometheus_client = PrometheusClient()
    postgres_client = PostgresClient()

    setup_started_at = utc_now()
    start_wall = setup_started_at
    start_epoch = start_wall.timestamp()
    failure: str | None = None
    phase_timings: dict[str, float] = {}
    terminal_counts: dict[str, int] = {}
    submissions: list[dict[str, Any]] = []
    responses: list[ClientResponse] = []

    try:
        setup_timer = time.perf_counter()
        docker_ops.down_volumes()
        docker_ops.up()
        docker_ops.scale_workers(int(scenario["worker_count"]))
        wait_for_compose_health(
            docker_ops,
            {
                "api": 1,
                "scheduler": 1,
                "worker": int(scenario["worker_count"]),
                "prometheus": 1,
            },
        )
        wait_for_services(api_client, prometheus_client)
        wait_for_prometheus_targets(prometheus_client, int(scenario["worker_count"]))
        phase_timings["setup_seconds"] = round(time.perf_counter() - setup_timer, 3)

        start_wall = utc_now()
        start_epoch = start_wall.timestamp()

        submission_timer = time.perf_counter()
        submissions, responses = submit_workload(api_client, scenario, run_id)
        phase_timings["submission_seconds"] = round(
            time.perf_counter() - submission_timer, 3
        )

        if not all(row.get("ok") for row in responses):
            failure = "one or more task submissions failed"

        apply_fault_if_configured(
            scenario.get("failure"),
            docker_ops,
            postgres_client,
            run_id,
            int(scenario["worker_count"]),
        )

        terminal_wait_timer = time.perf_counter()
        terminal_counts = wait_for_terminal_tasks(
            postgres_client,
            run_id,
            int(scenario["task_count"]),
            int(scenario["timeout_seconds"]),
        )
        phase_timings["terminal_wait_seconds"] = round(
            time.perf_counter() - terminal_wait_timer, 3
        )
    except Exception as exception:
        failure = failure or str(exception)
    finally:
        end_wall = utc_now()
        end_epoch = end_wall.timestamp()
        run_duration_seconds = max(0.001, end_epoch - start_epoch)
        prometheus_metrics = safe_export_prometheus(prometheus_client)
        prometheus_error = prometheus_export_error(prometheus_metrics)
        if prometheus_error:
            failure = failure or prometheus_error

        tasks, tasks_error = safe_fetch_tasks(postgres_client, run_id)
        if tasks_error:
            failure = failure or tasks_error
        elif len(tasks) != int(scenario["task_count"]):
            failure = (
                failure
                or f"expected {scenario['task_count']} task rows but exported {len(tasks)}"
            )

        should_write_debug_artifacts = debug_artifacts or failure is not None
        if should_write_debug_artifacts:
            write_json(run_dir / "prometheus_metrics.json", prometheus_metrics)
            try:
                prometheus_client.export_range_samples(
                    run_dir / "prometheus_samples.csv", start_epoch, end_epoch
                )
            except Exception as exception:
                write_csv(
                    run_dir / "prometheus_samples.csv",
                    [
                        {
                            "metric_name": "export_error",
                            "timestamp": "",
                            "value": "",
                            "labels": str(exception),
                        }
                    ],
                )

        enriched_tasks = enrich_task_rows(tasks)
        write_csv(run_dir / "tasks_snapshot.csv", enriched_tasks)

        summary = build_summary(
            run_id, scenario, tasks, prometheus_metrics, run_duration_seconds
        )
        summary["phase_timings"] = phase_timings
        summary["terminal_counts"] = terminal_counts
        if failure:
            summary["failure"] = failure
        write_json(run_dir / "summary.json", summary)

        metadata.update(
            {
                "start_time": start_wall.isoformat(),
                "end_time": end_wall.isoformat(),
                "run_duration_seconds": round(run_duration_seconds, 3),
                "phase_timings": phase_timings,
                "terminal_counts": terminal_counts,
                "failure": failure,
            }
        )
        write_json(run_dir / "run_metadata.json", metadata)

        if should_write_debug_artifacts:
            try:
                docker_ops.logs(run_dir / "logs" / "compose.log")
            except Exception as exception:
                log_path = run_dir / "logs" / "compose.log"
                log_path.parent.mkdir(parents=True, exist_ok=True)
                log_path.write_text(
                    f"Failed to export logs: {exception}\n", encoding="utf-8"
                )
            write_csv(run_dir / "submissions.csv", submissions)
            write_csv(
                run_dir / "client_responses.csv",
                [flatten_response(row) for row in responses],
            )

        if not keep_running:
            try:
                docker_ops.down_volumes()
            except Exception:
                pass

    if failure:
        print(f"Experiment failed: {failure}")
        print(f"Artifacts: {run_dir}")
        return 1

    print(f"Experiment completed successfully: {run_id}")
    print(f"Artifacts: {run_dir}")
    return 0


def flatten_response(row: ClientResponse) -> dict[str, Any]:
    output = dict(row)
    output["response"] = str(output.get("response"))
    return output


def safe_export_prometheus(prometheus_client: PrometheusClient) -> MetricsExport:
    try:
        return prometheus_client.export_instant_metrics()
    except Exception as exception:
        return {"export_error": {"error": str(exception)}}


def prometheus_export_error(metrics: MetricsExport | dict[str, Any]) -> str | None:
    top_level_error = metrics.get("export_error")
    if isinstance(top_level_error, str) and top_level_error:
        return f"Prometheus export failed: {top_level_error}"
    if isinstance(top_level_error, dict) and top_level_error.get("error"):
        return f"Prometheus export failed: {top_level_error['error']}"
    failed_metrics = [
        name
        for name, entry in metrics.items()
        if isinstance(entry, dict) and entry.get("error")
    ]
    if failed_metrics:
        return (
            f"Prometheus export failed for metrics: {', '.join(sorted(failed_metrics))}"
        )
    return None


def safe_fetch_tasks(
    postgres_client: TaskFetcher, run_id: str
) -> tuple[list[TaskRow], str | None]:
    try:
        return postgres_client.fetch_tasks(run_id), None
    except Exception as exception:
        return [], f"Postgres task export failed: {exception}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a distributed task scheduler experiment scenario"
    )
    parser.add_argument(
        "--scenario", required=True, type=Path, help="Path to scenario YAML file"
    )
    parser.add_argument(
        "--run-id", help="Optional run id. Defaults to scenario-name timestamp"
    )
    parser.add_argument(
        "--keep-running",
        action="store_true",
        help="Leave Docker Compose running after the run",
    )
    parser.add_argument(
        "--debug-artifacts",
        action="store_true",
        help="Write raw Prometheus, client, and log artifacts even on success",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    return run_scenario(
        args.scenario,
        args.run_id,
        args.keep_running,
        debug_artifacts=args.debug_artifacts,
    )


if __name__ == "__main__":
    raise SystemExit(main())
