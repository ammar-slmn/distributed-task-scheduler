from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


def scenario_filter(frame: pd.DataFrame, prefix: str) -> pd.DataFrame:
    if frame.empty or "scenario" not in frame.columns:
        return pd.DataFrame()
    return frame[frame["scenario"].astype(str).str.startswith(prefix)].copy()


def plot_bar(frame: pd.DataFrame, x: str, y: str, title: str, output: Path, hue: str | None = None) -> None:
    if frame.empty or x not in frame.columns or y not in frame.columns:
        return
    output.parent.mkdir(parents=True, exist_ok=True)
    plt.figure(figsize=(9, 5))
    if hue and hue in frame.columns:
        pivot = frame.pivot_table(index=x, columns=hue, values=y, aggfunc="mean")
        pivot.plot(kind="bar", ax=plt.gca())
    else:
        frame.groupby(x)[y].mean().plot(kind="bar", ax=plt.gca())
    plt.title(title)
    plt.ylabel(y)
    plt.tight_layout()
    plt.savefig(output)
    plt.close()


def plot_results(analysis_dir: Path) -> None:
    summary_path = analysis_dir / "summary_combined.csv"
    if not summary_path.exists():
        raise FileNotFoundError(f"Missing {summary_path}; run analyse_results.py first")

    summary = pd.read_csv(summary_path)
    plots_dir = analysis_dir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)
    for path in plots_dir.glob("*.png"):
        path.unlink()

    rq1 = scenario_filter(summary, "rq1_")
    rq2 = scenario_filter(summary, "rq2_")
    rq3 = scenario_filter(summary, "rq3_")

    plot_bar(rq1, "scenario", "reaper_recovered_count", "RQ1 Recovery Count", plots_dir / "rq1_lease_vs_recovery_count.png", hue="mode")
    plot_bar(rq1, "scenario", "reaper_recovery_latency_avg_ms", "RQ1 Average Recovery Latency", plots_dir / "rq1_lease_vs_recovery_latency_avg.png", hue="mode")
    plot_bar(rq1, "scenario", "end_to_end_latency_p95_ms", "RQ1 P95 End-to-End Latency", plots_dir / "rq1_lease_vs_p95_latency.png", hue="mode")
    plot_bar(rq1, "scenario", "duplicate_candidate_count", "RQ1 Duplicate Candidate Count", plots_dir / "rq1_lease_vs_duplicate_candidates.png", hue="mode")
    plot_bar(rq2, "scenario", "retry_count", "RQ2 Retry Count", plots_dir / "rq2_backoff_vs_retry_count.png", hue="mode")
    plot_bar(rq2, "scenario", "dlq_count", "RQ2 DLQ Publish Count", plots_dir / "rq2_backoff_vs_dlq_count.png", hue="mode")
    plot_bar(rq2, "scenario", "end_to_end_latency_p95_ms", "RQ2 P95 End-to-End Latency", plots_dir / "rq2_backoff_vs_p95_latency.png", hue="mode")
    plot_bar(rq2, "scenario", "queue_depth_p95", "RQ2 P95 Queue Depth", plots_dir / "rq2_backoff_vs_p95_queue_depth.png", hue="mode")
    throughput_column = "workload_throughput_tasks_per_second" if "workload_throughput_tasks_per_second" in summary.columns else "throughput_tasks_per_second"
    plot_bar(rq3, "scenario", throughput_column, "RQ3 Scenario Throughput", plots_dir / "rq3_scenario_vs_throughput.png", hue="mode")
    plot_bar(rq3, "scenario", "end_to_end_latency_p95_ms", "RQ3 Scenario P95 Latency", plots_dir / "rq3_scenario_vs_p95_latency.png", hue="mode")
    plot_bar(rq3, "scenario", "worker_finalize_guard_miss_count", "RQ3 Guard Misses", plots_dir / "rq3_scenario_vs_guard_misses.png", hue="mode")
    plot_bar(rq3, "scenario", "queue_depth_p95", "RQ3 P95 Queue Depth", plots_dir / "rq3_scenario_vs_p95_queue_depth.png", hue="mode")


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate report-ready experiment plots")
    parser.add_argument("--analysis-dir", type=Path, default=Path("experiments/results/analysis"))
    args = parser.parse_args()
    plot_results(args.analysis_dir)
    print(f"Plots written under {args.analysis_dir / 'plots'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
