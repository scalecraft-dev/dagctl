import sqlite3
import threading
from pathlib import Path

from ..models import IntervalTask, TaskResult, TaskState


class SQLiteBackend:
    def __init__(self, db_path: str | Path) -> None:
        version = sqlite3.sqlite_version_info
        if version < (3, 35, 0):
            raise RuntimeError(
                f"SQLite {sqlite3.sqlite_version} is too old. "
                f"dagctl requires SQLite 3.35.0+ for RETURNING clause support."
            )

        self._db_path = str(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS interval_tasks (
                task_id          TEXT PRIMARY KEY,
                run_id           TEXT NOT NULL,
                model_fqn        TEXT NOT NULL,
                interval_start_ms INTEGER NOT NULL,
                interval_end_ms  INTEGER NOT NULL,
                state            TEXT NOT NULL DEFAULT 'pending',
                attempt          INTEGER NOT NULL DEFAULT 0,
                max_retries      INTEGER NOT NULL DEFAULT 3,
                job_name         TEXT,
                started_at       TEXT,
                completed_at     TEXT,
                error_message    TEXT,
                heartbeat_at     TEXT,
                version          TEXT NOT NULL DEFAULT '',
                created_at       TEXT,
                superseded       INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        self._migrate()
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS task_dependencies (
                task_id            TEXT NOT NULL,
                depends_on_task_id TEXT NOT NULL,
                PRIMARY KEY (task_id, depends_on_task_id)
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_interval_tasks_run "
            "ON interval_tasks (run_id, state)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_interval_tasks_created "
            "ON interval_tasks (created_at)"
        )
        self._conn.commit()

    def _migrate(self) -> None:
        """Add columns that databases created by earlier versions lack.

        Several processes can open the same file at once (the scheduler, and
        `dagctl status` or `logs` beside it), so each addition tolerates
        another process having made it first.
        """
        def add_column(definition: str) -> bool:
            try:
                self._conn.execute(f"ALTER TABLE interval_tasks ADD COLUMN {definition}")
                return True
            except sqlite3.OperationalError as exc:
                if "duplicate column name" not in str(exc).lower():
                    raise
                return False

        columns = {
            row["name"] for row in self._conn.execute("PRAGMA table_info(interval_tasks)")
        }
        if "version" not in columns:
            add_column("version TEXT NOT NULL DEFAULT ''")
        if "superseded" not in columns:
            add_column("superseded INTEGER NOT NULL DEFAULT 0")
        if "created_at" not in columns and add_column("created_at TEXT"):
            # Existing rows have no creation time; count their age from now.
            self._conn.execute(
                "UPDATE interval_tasks SET created_at = datetime('now') WHERE created_at IS NULL"
            )

    def store_run(self, run_id: str, tasks: list[IntervalTask]) -> None:
        with self._lock:
            try:
                self._conn.execute("BEGIN")
                self._conn.executemany(
                    """
                    INSERT INTO interval_tasks
                        (task_id, run_id, model_fqn, interval_start_ms, interval_end_ms,
                         state, attempt, max_retries, version, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
                    """,
                    [
                        (
                            t.task_id,
                            run_id,
                            t.model_fqn,
                            t.interval_start_ms,
                            t.interval_end_ms,
                            t.state.value,
                            t.attempt,
                            t.max_retries,
                            t.version,
                        )
                        for t in tasks
                    ],
                )
                dep_rows = []
                for t in tasks:
                    for dep_id in t.dependencies:
                        dep_rows.append((t.task_id, dep_id))
                if dep_rows:
                    self._conn.executemany(
                        "INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES (?, ?)",
                        dep_rows,
                    )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def get_runnable_tasks(
        self, run_id: str, limit: int = 1
    ) -> list[IntervalTask]:
        with self._lock:
            try:
                self._conn.execute("BEGIN EXCLUSIVE")
                rows = self._conn.execute(
                    """
                    UPDATE interval_tasks
                    SET state = 'running',
                        started_at = datetime('now'),
                        heartbeat_at = datetime('now')
                    WHERE task_id IN (
                        SELECT t.task_id FROM interval_tasks t
                        WHERE t.run_id = ?
                          AND t.state = 'pending'
                          AND NOT EXISTS (
                              SELECT 1 FROM task_dependencies d
                              JOIN interval_tasks dep ON dep.task_id = d.depends_on_task_id
                              WHERE d.task_id = t.task_id
                                AND dep.state != 'succeeded'
                          )
                        LIMIT ?
                    )
                    RETURNING *
                    """,
                    (run_id, limit),
                ).fetchall()
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def find_runnable_tasks(
        self, run_id: str, limit: int = 1
    ) -> list[IntervalTask]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT t.* FROM interval_tasks t
                WHERE t.run_id = ?
                  AND t.state = 'pending'
                  AND NOT EXISTS (
                      SELECT 1 FROM task_dependencies d
                      JOIN interval_tasks dep ON dep.task_id = d.depends_on_task_id
                      WHERE d.task_id = t.task_id
                        AND dep.state != 'succeeded'
                  )
                LIMIT ?
                """,
                (run_id, limit),
            ).fetchall()

            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def claim_tasks(
        self, run_id: str, task_ids: list[str], job_name: str | None = None
    ) -> list[IntervalTask]:
        if not task_ids:
            return []

        with self._lock:
            placeholders = ",".join("?" for _ in task_ids)
            try:
                self._conn.execute("BEGIN EXCLUSIVE")
                rows = self._conn.execute(
                    f"""
                    UPDATE interval_tasks
                    SET state = 'running',
                        job_name = ?,
                        started_at = datetime('now'),
                        heartbeat_at = datetime('now')
                    WHERE task_id IN ({placeholders})
                      AND run_id = ?
                      AND state = 'pending'
                    RETURNING *
                    """,
                    [job_name] + task_ids + [run_id],
                ).fetchall()
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def transition(
        self,
        task_id: str,
        from_state: TaskState,
        to_state: TaskState,
        result: TaskResult | None = None,
    ) -> bool:
        error_message = result.error_message if result else None
        superseded = 1 if (result and result.superseded) else 0

        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                if to_state in (TaskState.SUCCEEDED, TaskState.FAILED):
                    cur = self._conn.execute(
                        """
                        UPDATE interval_tasks
                        SET state = ?, error_message = ?, completed_at = datetime('now'),
                            superseded = ?
                        WHERE task_id = ? AND state = ?
                        """,
                        (to_state.value, error_message, superseded, task_id, from_state.value),
                    )
                else:
                    cur = self._conn.execute(
                        """
                        UPDATE interval_tasks
                        SET state = ?, error_message = ?
                        WHERE task_id = ? AND state = ?
                        """,
                        (to_state.value, error_message, task_id, from_state.value),
                    )
                rowcount = cur.rowcount
                self._conn.commit()
                return rowcount == 1
            except Exception:
                self._conn.rollback()
                raise

    def retry(self, run_id: str, task_id: str) -> bool:
        with self._lock:
            try:
                self._conn.execute("BEGIN EXCLUSIVE")
                row = self._conn.execute(
                    """
                    SELECT state, attempt, max_retries
                    FROM interval_tasks
                    WHERE task_id = ? AND run_id = ?
                    """,
                    (task_id, run_id),
                ).fetchone()

                if row is None:
                    self._conn.rollback()
                    return False

                if row["state"] != TaskState.FAILED.value:
                    self._conn.rollback()
                    return False

                if row["attempt"] >= row["max_retries"]:
                    self._conn.rollback()
                    return False

                self._conn.execute(
                    """
                    UPDATE interval_tasks
                    SET state = 'pending',
                        attempt = attempt + 1,
                        error_message = NULL,
                        completed_at = NULL,
                        started_at = NULL,
                        heartbeat_at = NULL
                    WHERE task_id = ?
                    """,
                    (task_id,),
                )
                self._conn.commit()
                return True
            except Exception:
                self._conn.rollback()
                raise

    def heartbeat(self, task_ids: list[str]) -> None:
        if not task_ids:
            return
        with self._lock:
            placeholders = ",".join("?" for _ in task_ids)
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    f"""
                    UPDATE interval_tasks
                    SET heartbeat_at = datetime('now')
                    WHERE task_id IN ({placeholders})
                    """,
                    task_ids,
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def recover_stale(self, timeout_seconds: int = 300) -> list[str]:
        with self._lock:
            try:
                self._conn.execute("BEGIN EXCLUSIVE")
                rows = self._conn.execute(
                    """
                    UPDATE interval_tasks
                    SET state = 'pending',
                        job_name = NULL,
                        started_at = NULL,
                        heartbeat_at = NULL
                    WHERE state = 'running'
                      AND heartbeat_at < datetime('now', ? || ' seconds')
                    RETURNING task_id
                    """,
                    (f"-{timeout_seconds}",),
                ).fetchall()
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            return [row["task_id"] for row in rows]

    def get_stale_running_tasks(
        self, timeout_seconds: int = 300
    ) -> list[IntervalTask]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM interval_tasks
                WHERE state = 'running'
                  AND heartbeat_at < datetime('now', ? || ' seconds')
                """,
                (f"-{timeout_seconds}",),
            ).fetchall()

            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def get_tasks_by_ids(self, task_ids: list[str]) -> list[IntervalTask]:
        if not task_ids:
            return []
        with self._lock:
            placeholders = ",".join("?" for _ in task_ids)
            rows = self._conn.execute(
                f"SELECT * FROM interval_tasks WHERE task_id IN ({placeholders})",
                task_ids,
            ).fetchall()

            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def revert_to_pending(self, task_ids: list[str]) -> None:
        if not task_ids:
            return
        with self._lock:
            placeholders = ",".join("?" for _ in task_ids)
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    f"""
                    UPDATE interval_tasks
                    SET state = 'pending',
                        job_name = NULL,
                        started_at = NULL,
                        heartbeat_at = NULL
                    WHERE task_id IN ({placeholders})
                      AND state = 'running'
                    """,
                    task_ids,
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def get_run_summary(self, run_id: str) -> dict[TaskState, int]:
        with self._lock:
            return self._get_run_summary_unlocked(run_id)

    def _get_run_summary_unlocked(self, run_id: str) -> dict[TaskState, int]:
        rows = self._conn.execute(
            """
            SELECT state, COUNT(*) as cnt
            FROM interval_tasks
            WHERE run_id = ?
            GROUP BY state
            """,
            (run_id,),
        ).fetchall()
        summary: dict[TaskState, int] = {}
        for row in rows:
            summary[TaskState(row["state"])] = row["cnt"]
        return summary

    def get_task_states(self, run_id: str) -> list[IntervalTask]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM interval_tasks WHERE run_id = ?",
                (run_id,),
            ).fetchall()
            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def get_task_history(
        self,
        model_fqn: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[IntervalTask]:
        with self._lock:
            if model_fqn:
                rows = self._conn.execute(
                    """
                    SELECT * FROM interval_tasks
                    WHERE model_fqn = ?
                    ORDER BY completed_at DESC
                    LIMIT ? OFFSET ?
                    """,
                    (model_fqn, limit, offset),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT * FROM interval_tasks
                    ORDER BY completed_at DESC
                    LIMIT ? OFFSET ?
                    """,
                    (limit, offset),
                ).fetchall()
            result = []
            for row in rows:
                deps = self._get_dependencies(row["task_id"])
                result.append(self._row_to_task(row, deps))
            return result

    def _get_dependencies(self, task_id: str) -> frozenset[str]:
        rows = self._conn.execute(
            "SELECT depends_on_task_id FROM task_dependencies WHERE task_id = ?",
            (task_id,),
        ).fetchall()
        return frozenset(row["depends_on_task_id"] for row in rows)

    def _row_to_task(self, row: sqlite3.Row, deps: frozenset[str]) -> IntervalTask:
        return IntervalTask(
            task_id=row["task_id"],
            run_id=row["run_id"],
            model_fqn=row["model_fqn"],
            interval_start_ms=row["interval_start_ms"],
            interval_end_ms=row["interval_end_ms"],
            state=TaskState(row["state"]),
            dependencies=deps,
            attempt=row["attempt"],
            max_retries=row["max_retries"],
            job_name=row["job_name"],
            started_at=row["started_at"],
            completed_at=row["completed_at"],
            heartbeat_at=row["heartbeat_at"],
            error_message=row["error_message"],
            version=row["version"],
        )

    def get_failure_streaks(
        self, window_seconds: int
    ) -> dict[tuple[str, str, int, int], tuple[int, float]]:
        """Recent runs in which a piece of work ended failed.

        Keyed by (model_fqn, version, interval_start_ms, interval_end_ms);
        the value is (number of failed runs in the window, time of the last
        one as epoch seconds). A task only stays in the failed state once its
        in-run retries are used up, so each counted row is one run. Failures
        caused by the environment changing underneath a task are not counted.
        """
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT model_fqn, version, interval_start_ms, interval_end_ms,
                       COUNT(*) AS failures,
                       MAX(CAST(strftime('%s', completed_at) AS INTEGER)) AS last_failed
                FROM interval_tasks
                WHERE state = 'failed'
                  AND superseded = 0
                  AND completed_at IS NOT NULL
                  AND completed_at >= datetime('now', ?)
                GROUP BY model_fqn, version, interval_start_ms, interval_end_ms
                """,
                (f"-{int(window_seconds)} seconds",),
            ).fetchall()
        return {
            (
                row["model_fqn"], row["version"],
                row["interval_start_ms"], row["interval_end_ms"],
            ): (row["failures"], float(row["last_failed"]))
            for row in rows
        }

    def prune(self, older_than_seconds: int) -> int:
        """Delete tasks created longer ago than the given age. Returns the count.

        Running tasks are kept whatever their age: a Job may still report on them.
        """
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                cur = self._conn.execute(
                    """
                    DELETE FROM interval_tasks
                    WHERE state != 'running'
                      AND created_at IS NOT NULL
                      AND created_at < datetime('now', ?)
                    """,
                    (f"-{int(older_than_seconds)} seconds",),
                )
                deleted = cur.rowcount
                if deleted:
                    self._conn.execute(
                        """
                        DELETE FROM task_dependencies
                        WHERE task_id NOT IN (SELECT task_id FROM interval_tasks)
                        """
                    )
                self._conn.commit()
                return deleted
            except Exception:
                self._conn.rollback()
                raise

    def close(self) -> None:
        self._conn.close()
