from __future__ import annotations

import unittest
from datetime import datetime, timezone

from test_bootstrap import add_repo_root_to_path

add_repo_root_to_path()

from experiments.lib.scenario_loader import DEFAULT_CONFIG, validate_scenario
from experiments.lib.summary import build_summary, enrich_task_rows, percentile
from experiments.lib.types import (
    EXECUTION_MODE_HYBRID_LEASED,
    TASK_STATUS_SUCCEEDED,
    TASK_TYPE_POISON_FAIL,
    TASK_TYPE_SLEEP,
)
from experiments.lib.workload import expand_task_mix


class SummaryTest(unittest.TestCase):
    def test_percentile_interpolates_values(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)
        self.assertEqual(percentile([1, 2, 3, 4], 95), 3.85)

    def test_enrich_task_rows_adds_derived_columns(self) -> None:
        rows = enrich_task_rows([
            {
                "status": TASK_STATUS_SUCCEEDED,
                "attempts": 2,
                "dead_reason": None,
                "created_at": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
                "started_at": datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
                "finished_at": datetime(2026, 1, 1, 0, 0, 3, tzinfo=timezone.utc),
            }
        ])

        self.assertEqual(rows[0]["end_to_end_latency_ms"], 3000)
        self.assertEqual(rows[0]["queue_wait_ms"], 1000)
        self.assertEqual(rows[0]["execution_window_ms"], 2000)
        self.assertTrue(rows[0]["is_duplicate_candidate"])

    def test_build_summary_uses_postgres_rows_for_latency(self) -> None:
        scenario = dict(DEFAULT_CONFIG)
        scenario.update({"name": "test", "mode": EXECUTION_MODE_HYBRID_LEASED, "task_count": 1})
        validate_scenario(scenario)

        summary = build_summary(
            "run-1",
            scenario,
            [
                {
                    "status": TASK_STATUS_SUCCEEDED,
                    "attempts": 1,
                    "dead_reason": None,
                    "created_at": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
                    "started_at": datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
                    "finished_at": datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc),
                }
            ],
            {},
            2.0,
        )

        self.assertEqual(summary["succeeded_count"], 1)
        self.assertEqual(summary["end_to_end_latency_p95_ms"], 2000)
        self.assertEqual(summary["throughput_tasks_per_second"], 0.5)
        self.assertEqual(summary["postgres_attempt_total"], 1)


class WorkloadTest(unittest.TestCase):
    def test_expand_task_mix_preserves_small_ratio_counts(self) -> None:
        tasks = expand_task_mix([
            {"task_type": TASK_TYPE_SLEEP, "ratio": 0.8, "payload": {}},
            {"task_type": TASK_TYPE_POISON_FAIL, "ratio": 0.2, "payload": {}},
        ], 40)

        counts = {
            task_type: sum(1 for task in tasks if task["task_type"] == task_type)
            for task_type in {TASK_TYPE_SLEEP, TASK_TYPE_POISON_FAIL}
        }

        self.assertEqual(counts[TASK_TYPE_SLEEP], 32)
        self.assertEqual(counts[TASK_TYPE_POISON_FAIL], 8)


if __name__ == "__main__":
    unittest.main()
