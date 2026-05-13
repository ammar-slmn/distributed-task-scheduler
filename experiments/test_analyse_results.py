from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from test_bootstrap import add_repo_root_to_path

add_repo_root_to_path()

from experiments.analysis.analyse_results import analyse, combine_summaries, queue_depth_by_run, read_csvs
from experiments.lib.types import (
    EXECUTION_MODE_HYBRID_LEASED,
    TASK_STATUS_DEAD,
    TASK_STATUS_SUCCEEDED,
)


class AnalyseResultsTest(unittest.TestCase):
    def test_combine_summaries_prefers_json_for_same_result_dir(self) -> None:
        summary_json = pd.DataFrame([
            {"run_id": "run-json", "result_dir": "results/run-1", "source": "json"},
        ])
        summary_csv = pd.DataFrame([
            {"run_id": "run-csv-duplicate", "result_dir": "results/run-1", "source": "csv"},
            {"run_id": "run-csv-legacy", "result_dir": "results/run-2", "source": "csv"},
        ])

        combined = combine_summaries(summary_json, summary_csv)

        self.assertEqual(list(combined["run_id"]), ["run-json", "run-csv-legacy"])

    def test_read_csvs_derives_run_id_from_run_directory(self) -> None:
        with TemporaryDirectory() as tmp_dir:
            run_dir = Path(tmp_dir) / "runs" / "run-1"
            run_dir.mkdir(parents=True)
            (run_dir / "tasks_snapshot.csv").write_text(f"status\n{TASK_STATUS_SUCCEEDED}\n", encoding="utf-8")

            tasks = read_csvs(Path(tmp_dir), "tasks_snapshot.csv")

        self.assertEqual(list(tasks["run_id"]), ["run-1"])

    def test_analyse_writes_status_breakdown_for_matrix_layout(self) -> None:
        with TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            run_dir = root / "runs" / "run-1"
            run_dir.mkdir(parents=True)
            (run_dir / "summary.json").write_text(
                f'{{"run_id":"run-1","scenario":"rq1_test","mode":"{EXECUTION_MODE_HYBRID_LEASED}","success_rate":1.0}}',
                encoding="utf-8",
            )
            (run_dir / "tasks_snapshot.csv").write_text(
                f"status\n{TASK_STATUS_SUCCEEDED}\n{TASK_STATUS_DEAD}\n",
                encoding="utf-8",
            )

            analysis_dir = analyse(root)
            status = pd.read_csv(analysis_dir / "status_breakdown.csv")

        self.assertEqual(set(status["status"]), {TASK_STATUS_SUCCEEDED, TASK_STATUS_DEAD})
        self.assertEqual(set(status["run_id"]), {"run-1"})

    def test_queue_depth_by_run_summarises_prometheus_samples(self) -> None:
        samples = pd.DataFrame([
            {"run_id": "run-1", "metric_name": "tasks_queue_depth", "value": "0"},
            {"run_id": "run-1", "metric_name": "tasks_queue_depth", "value": "10"},
            {"run_id": "run-1", "metric_name": "tasks_queue_depth", "value": "20"},
            {"run_id": "run-1", "metric_name": "tasks_running_count", "value": "2"},
        ])
        summary = pd.DataFrame([
            {"run_id": "run-1", "scenario": "rq2_test", "mode": EXECUTION_MODE_HYBRID_LEASED},
        ])

        queue_depth = queue_depth_by_run(samples, summary)

        self.assertEqual(queue_depth.loc[0, "queue_depth_sample_count"], 3)
        self.assertEqual(queue_depth.loc[0, "queue_depth_max"], 20)
        self.assertEqual(queue_depth.loc[0, "scenario"], "rq2_test")


if __name__ == "__main__":
    unittest.main()
