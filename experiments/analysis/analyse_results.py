from __future__ import annotations

import argparse
import ast
import json
import sys
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from experiments.lib.types import JsonObject


def read_csvs(results_root: Path, name: str) -> pd.DataFrame:
    frames = []
    for path in sorted(
        {
            *results_root.glob(f"*/{name}"),
            *results_root.glob(f"runs/*/{name}"),
            *results_root.glob(f"*/runs/*/{name}"),
        }
    ):
        try:
            frame = pd.read_csv(path)
            frame["result_dir"] = str(path.parent)
            if "run_id" not in frame.columns:
                frame["run_id"] = path.parent.name
            frames.append(frame)
        except pd.errors.EmptyDataError:
            continue
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def read_json_summaries(results_root: Path) -> pd.DataFrame:
    rows: list[JsonObject] = []
    paths = sorted(
        {
            *results_root.glob("*/summary.json"),
            *results_root.glob("runs/*/summary.json"),
            *results_root.glob("*/runs/*/summary.json"),
        }
    )
    for path in paths:
        try:
            with path.open("r", encoding="utf-8") as handle:
                row = json.load(handle)
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(row, dict):
            row["result_dir"] = str(path.parent)
            rows.append(row)
    return pd.DataFrame(rows)


def combine_summaries(
    summary_json: pd.DataFrame, summary_csv: pd.DataFrame
) -> pd.DataFrame:
    if summary_json.empty:
        return summary_csv
    if summary_csv.empty or "result_dir" not in summary_csv.columns:
        return summary_json

    json_result_dirs = (
        set(summary_json["result_dir"].dropna())
        if "result_dir" in summary_json.columns
        else set()
    )
    legacy_csv = summary_csv[~summary_csv["result_dir"].isin(json_result_dirs)]
    return (
        pd.concat([summary_json, legacy_csv], ignore_index=True)
        if not legacy_csv.empty
        else summary_json
    )


def write_breakdown(summary: pd.DataFrame, column: str, output: Path) -> None:
    rows = []
    if column not in summary.columns:
        pd.DataFrame().to_csv(output, index=False)
        return
    for _, row in summary.iterrows():
        value = row.get(column)
        if value is None or (not isinstance(value, dict) and pd.isna(value)):
            continue
        parsed = value
        if not isinstance(parsed, dict):
            try:
                parsed = ast.literal_eval(str(value))
            except (ValueError, SyntaxError):
                parsed = {}
        if isinstance(parsed, dict):
            for key, count in parsed.items():
                rows.append(
                    {
                        "run_id": row.get("run_id"),
                        "scenario": row.get("scenario"),
                        "mode": row.get("mode"),
                        "value": key,
                        "count": count,
                    }
                )
    pd.DataFrame(rows).to_csv(output, index=False)


def write_report_summary(summary: pd.DataFrame, output: Path) -> None:
    group_columns = [
        column for column in ["scenario", "mode"] if column in summary.columns
    ]
    metric_columns = [
        "success_rate",
        "dead_rate",
        "workload_throughput_tasks_per_second",
        "end_to_end_latency_p95_ms",
        "queue_wait_p95_ms",
        "execution_window_p95_ms",
        "duplicate_candidate_count",
        "retry_count",
        "dlq_count",
        "reaper_recovered_count",
        "scheduler_stale_dispatch_recovered_count",
        "reaper_recovery_latency_avg_ms",
        "worker_finalize_guard_miss_count",
        "worker_lease_acquire_miss_count",
        "queue_depth_max",
        "queue_depth_p95",
        "queue_depth_mean",
    ]
    existing_metrics = [
        column for column in metric_columns if column in summary.columns
    ]
    if summary.empty or not group_columns or not existing_metrics:
        pd.DataFrame().to_csv(output, index=False)
        return

    numeric_summary = summary.copy()
    for column in existing_metrics:
        numeric_summary[column] = pd.to_numeric(
            numeric_summary[column], errors="coerce"
        )
    grouped = numeric_summary.groupby(group_columns, dropna=False)[
        existing_metrics
    ].agg(["count", "mean", "std", "min", "max"])
    grouped.columns = [
        "_".join(column).rstrip("_") for column in grouped.columns.to_flat_index()
    ]
    grouped.reset_index().to_csv(output, index=False)


def queue_depth_by_run(samples: pd.DataFrame, summary: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "run_id",
        "scenario",
        "mode",
        "queue_depth_sample_count",
        "queue_depth_max",
        "queue_depth_p95",
        "queue_depth_mean",
    ]
    if samples.empty or not {"run_id", "metric_name", "value"}.issubset(samples.columns):
        return pd.DataFrame(columns=columns)

    queue_depth = samples[samples["metric_name"] == "tasks_queue_depth"].copy()
    if queue_depth.empty:
        return pd.DataFrame(columns=columns)

    queue_depth["value"] = pd.to_numeric(queue_depth["value"], errors="coerce")
    queue_depth = queue_depth.dropna(subset=["value"])
    if queue_depth.empty:
        return pd.DataFrame(columns=columns)

    grouped = queue_depth.groupby("run_id")["value"].agg(
        queue_depth_sample_count="count",
        queue_depth_max="max",
        queue_depth_p95=lambda values: values.quantile(0.95),
        queue_depth_mean="mean",
    )
    grouped = grouped.round(3).reset_index()

    if not summary.empty and {"run_id", "scenario", "mode"}.issubset(summary.columns):
        grouped = grouped.merge(
            summary[["run_id", "scenario", "mode"]].drop_duplicates("run_id"),
            on="run_id",
            how="left",
        )
    else:
        grouped["scenario"] = None
        grouped["mode"] = None

    return grouped[columns]


def analyse(results_root: Path) -> Path:
    analysis_dir = results_root / "analysis"
    analysis_dir.mkdir(parents=True, exist_ok=True)

    summary_json = read_json_summaries(results_root)
    summary_csv = read_csvs(results_root, "summary.csv")
    summary = combine_summaries(summary_json, summary_csv)
    tasks = read_csvs(results_root, "tasks_snapshot.csv")
    samples = read_csvs(results_root, "prometheus_samples.csv")
    queue_depth = queue_depth_by_run(samples, summary)

    if not queue_depth.empty and "run_id" in summary.columns:
        summary = summary.merge(
            queue_depth[
                [
                    "run_id",
                    "queue_depth_sample_count",
                    "queue_depth_max",
                    "queue_depth_p95",
                    "queue_depth_mean",
                ]
            ],
            on="run_id",
            how="left",
        )

    summary.to_csv(analysis_dir / "summary_combined.csv", index=False)
    write_report_summary(summary, analysis_dir / "report_summary.csv")
    queue_depth.to_csv(analysis_dir / "queue_depth_by_run.csv", index=False)

    latency_columns = [
        "run_id",
        "scenario",
        "mode",
        "end_to_end_latency_p50_ms",
        "end_to_end_latency_p95_ms",
        "end_to_end_latency_p99_ms",
        "queue_wait_p95_ms",
        "execution_window_p95_ms",
    ]
    existing_latency_columns = [
        column for column in latency_columns if column in summary.columns
    ]
    summary[existing_latency_columns].to_csv(
        analysis_dir / "latency_by_run.csv", index=False
    ) if existing_latency_columns else pd.DataFrame().to_csv(
        analysis_dir / "latency_by_run.csv", index=False
    )

    if not tasks.empty and {"run_id", "status"}.issubset(tasks.columns):
        tasks.groupby(["run_id", "status"]).size().reset_index(name="count").to_csv(
            analysis_dir / "status_breakdown.csv", index=False
        )
    else:
        pd.DataFrame().to_csv(analysis_dir / "status_breakdown.csv", index=False)

    write_breakdown(
        summary, "dead_reason_breakdown", analysis_dir / "dead_reason_breakdown.csv"
    )
    write_breakdown(
        summary, "attempt_distribution", analysis_dir / "attempt_distribution.csv"
    )

    recovery_columns = [
        "run_id",
        "scenario",
        "mode",
        "reaper_recovered_count",
        "scheduler_stale_dispatch_recovered_count",
        "reaper_recovery_latency_avg_ms",
        "worker_finalize_guard_miss_count",
        "worker_lease_acquire_miss_count",
    ]
    existing_recovery_columns = [
        column for column in recovery_columns if column in summary.columns
    ]
    summary[existing_recovery_columns].to_csv(
        analysis_dir / "recovery_metrics.csv", index=False
    ) if existing_recovery_columns else pd.DataFrame().to_csv(
        analysis_dir / "recovery_metrics.csv", index=False
    )

    return analysis_dir


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Combine experiment result artifacts into analysis CSVs"
    )
    parser.add_argument(
        "--results", type=Path, default=REPO_ROOT / "experiments" / "results"
    )
    args = parser.parse_args()
    analysis_dir = analyse(args.results)
    print(f"Analysis written to {analysis_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
