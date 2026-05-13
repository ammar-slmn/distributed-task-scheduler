from __future__ import annotations

import psycopg
from psycopg.rows import dict_row

from experiments.lib.types import TaskRow


TASK_EXPORT_SQL = """
SELECT
  id,
  task_type,
  status,
  attempts,
  max_retries,
  scheduled_time,
  dispatched_at,
  lease_owner,
  lease_expires_at,
  heartbeat_at,
  started_at,
  finished_at,
  created_at,
  updated_at,
  dead_reason,
  last_error,
  correlation_id
FROM tasks
WHERE correlation_id LIKE %s ESCAPE '\\'
ORDER BY id
"""


def correlation_id_pattern(run_id: str) -> str:
    escaped = run_id.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"{escaped}:%"


class PostgresClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 5433, dbname: str = "tasks", user: str = "tasks", password: str = "tasks"):
        self.conninfo = f"host={host} port={port} dbname={dbname} user={user} password={password}"

    def _connect(self):
        return psycopg.connect(self.conninfo, row_factory=dict_row)

    def fetch_tasks(self, run_id: str) -> list[TaskRow]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(TASK_EXPORT_SQL, (correlation_id_pattern(run_id),))
                return [dict(row) for row in cursor.fetchall()]

    def count_running(self, run_id: str) -> int:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) AS count FROM tasks WHERE correlation_id LIKE %s ESCAPE '\\' AND status = 'RUNNING'",
                    (correlation_id_pattern(run_id),),
                )
                return int(cursor.fetchone()["count"])

    def task_status_counts(self, run_id: str) -> dict[str, int]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT
                      COUNT(*) AS total_count,
                      COUNT(*) FILTER (WHERE status IN ('SUCCEEDED', 'DEAD')) AS terminal_count,
                      COUNT(*) FILTER (WHERE status = 'QUEUED') AS queued_count,
                      COUNT(*) FILTER (WHERE status = 'RETRYING') AS retrying_count,
                      COUNT(*) FILTER (WHERE status = 'RUNNING') AS running_count,
                      COUNT(*) FILTER (WHERE status = 'SUCCEEDED') AS succeeded_count,
                      COUNT(*) FILTER (WHERE status = 'DEAD') AS dead_count
                    FROM tasks
                    WHERE correlation_id LIKE %s ESCAPE '\\'
                    """,
                    (correlation_id_pattern(run_id),),
                )
                return dict(cursor.fetchone())
