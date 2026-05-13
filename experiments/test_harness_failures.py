from __future__ import annotations

import unittest

from test_bootstrap import add_repo_root_to_path

add_repo_root_to_path()

from experiments.run_experiment import prometheus_export_error, safe_fetch_tasks
from experiments.lib.types import TaskRow


class HarnessFailureTest(unittest.TestCase):
    def test_prometheus_export_error_detects_top_level_failure(self) -> None:
        self.assertEqual(
            prometheus_export_error({"export_error": "connection refused"}),
            "Prometheus export failed: connection refused",
        )

    def test_prometheus_export_error_detects_metric_failures(self) -> None:
        error = prometheus_export_error({
            "tasks_retry_scheduled_total": {"query": "sum(tasks_retry_scheduled_total)", "error": "timeout"},
            "tasks_dlq_published_total": {"query": "sum(tasks_dlq_published_total)", "result": []},
        })

        self.assertEqual(error, "Prometheus export failed for metrics: tasks_retry_scheduled_total")

    def test_safe_fetch_tasks_returns_error_message(self) -> None:
        class FailingPostgresClient:
            def fetch_tasks(self, run_id: str) -> list[TaskRow]:
                raise RuntimeError(f"database unavailable for {run_id}")

        rows, error = safe_fetch_tasks(FailingPostgresClient(), "run-1")

        self.assertEqual(rows, [])
        self.assertEqual(error, "Postgres task export failed: database unavailable for run-1")


if __name__ == "__main__":
    unittest.main()
