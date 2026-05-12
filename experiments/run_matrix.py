from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from experiments.analysis.analyse_results import analyse
from experiments.analysis.plot_results import plot_results
from experiments.lib.result_writer import write_csv, write_json
from experiments.lib.run_ids import safe_run_name, utc_timestamp
from experiments.lib.scenario_loader import load_scenario
from experiments.run_experiment import run_scenario


MATRIX_SUMMARY_COLUMNS = [
    "scenario",
    "mode",
    "run_id",
    "iteration",
    "exit_code",
    "task_count",
    "terminal_count",
    "succeeded_count",
    "dead_count",
    "success_rate",
    "dead_rate",
    "workload_throughput_tasks_per_second",
    "end_to_end_latency_p95_ms",
    "duplicate_candidate_count",
    "postgres_attempt_total",
    "retry_count",
    "dlq_count",
    "reaper_recovered_count",
    "scheduler_stale_dispatch_recovered_count",
    "reaper_recovery_latency_avg_ms",
    "worker_finalize_guard_miss_count",
    "worker_lease_acquire_miss_count",
    "scenario_file",
    "run_dir",
]


def collect_scenarios(paths: list[Path], scenario_dir: Path | None, pattern: str) -> list[Path]:
    collected = list(paths)
    if scenario_dir is not None:
        collected.extend(sorted(scenario_dir.glob(pattern)))
    unique: list[Path] = []
    seen: set[Path] = set()
    for path in collected:
        resolved = path.resolve()
        if resolved not in seen:
            unique.append(path)
            seen.add(resolved)
    return unique


def run_matrix(
    scenarios: list[Path],
    repeat: int,
    run_prefix: str,
    keep_running: bool,
    continue_on_failure: bool,
    matrix_id: str | None = None,
    debug_artifacts: bool = False,
) -> int:
    if repeat <= 0:
        raise ValueError("repeat must be positive")
    if not scenarios:
        raise ValueError("at least one scenario is required")

    matrix_started_at = utc_timestamp()
    matrix_id = matrix_id or f"{safe_run_name(run_prefix)}-{matrix_started_at}"
    matrix_dir = REPO_ROOT / "experiments" / "results" / matrix_id
    runs_dir = matrix_dir / "runs"
    matrix_dir.mkdir(parents=True, exist_ok=False)
    results: list[dict[str, object]] = []
    exit_code = 0

    for scenario_path in scenarios:
        scenario = load_scenario(scenario_path)
        scenario_repeat = repeat if repeat > 1 else int(scenario.get("repeat", 1))
        for iteration in range(1, scenario_repeat + 1):
            run_id = f"{safe_run_name(run_prefix)}-{safe_run_name(scenario['name'])}-r{iteration}-{utc_timestamp()}"
            print(f"Running {scenario_path} iteration {iteration}/{scenario_repeat} as {run_id}")
            result = run_scenario(
                scenario_path,
                run_id_arg=run_id,
                keep_running=keep_running,
                results_root=runs_dir,
                debug_artifacts=debug_artifacts,
            )
            run_dir = runs_dir / run_id
            row = {
                "scenario_file": str(scenario_path),
                "scenario": scenario["name"],
                "iteration": iteration,
                "run_id": run_id,
                "exit_code": result,
                "run_dir": str(run_dir),
            }
            row.update(load_run_summary(run_dir))
            results.append(row)
            if result != 0:
                exit_code = result
                if not continue_on_failure:
                    finish_matrix(matrix_dir, matrix_started_at, results)
                    return exit_code

    finish_matrix(matrix_dir, matrix_started_at, results)
    return exit_code


def finish_matrix(matrix_dir: Path, matrix_started_at: str, results: list[dict[str, object]]) -> None:
    write_json(matrix_dir / "matrix_summary.json", {"matrix_started_at": matrix_started_at, "runs": results})
    write_csv(matrix_dir / "matrix_summary.csv", results, MATRIX_SUMMARY_COLUMNS)
    analysis_dir = analyse(matrix_dir)
    plot_results(analysis_dir)
    print(f"Matrix summary written to {matrix_dir / 'matrix_summary.json'}")
    print(f"Analysis written to {analysis_dir}")


def load_run_summary(run_dir: Path) -> dict[str, object]:
    try:
        with (run_dir / "summary.json").open("r", encoding="utf-8") as handle:
            summary = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return {}
    return summary if isinstance(summary, dict) else {}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run multiple experiment scenarios sequentially")
    parser.add_argument("--scenario", action="append", type=Path, default=[], help="Scenario YAML file. Can be supplied more than once")
    parser.add_argument("--scenario-dir", type=Path, help="Directory of scenario YAML files")
    parser.add_argument("--pattern", default="*.yaml", help="Glob pattern used with --scenario-dir")
    parser.add_argument("--repeat", type=int, default=1, help="Repeat count override. Use 1 to honor scenario repeat fields")
    parser.add_argument("--run-prefix", default="calibration", help="Run id prefix")
    parser.add_argument("--matrix-id", help="Optional result folder name under experiments/results")
    parser.add_argument("--keep-running", action="store_true", help="Leave Docker Compose running after each run")
    parser.add_argument("--continue-on-failure", action="store_true", help="Run remaining scenarios after a failure")
    parser.add_argument("--debug-artifacts", action="store_true", help="Write raw artifacts for each run even on success")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    scenarios = collect_scenarios(args.scenario, args.scenario_dir, args.pattern)
    return run_matrix(
        scenarios,
        args.repeat,
        args.run_prefix,
        args.keep_running,
        args.continue_on_failure,
        args.matrix_id,
        args.debug_artifacts,
    )


if __name__ == "__main__":
    raise SystemExit(main())
