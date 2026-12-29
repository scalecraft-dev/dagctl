"""Custom console for capturing execution statistics."""

import logging
import typing as t

from sqlmesh.core.console import TerminalConsole
from sqlmesh.core.snapshot import Snapshot, SnapshotId
from sqlmesh.core.snapshot.execution_tracker import QueryExecutionStats

logger = logging.getLogger(__name__)


class StatsCapturingConsole(TerminalConsole):
    def __init__(self) -> None:
        super().__init__()
        self.captured_stats: dict[str, QueryExecutionStats] = {}
        self.captured_errors: dict[str, str] = {}

    def update_snapshot_evaluation_progress(
        self,
        snapshot: Snapshot,
        interval: t.Tuple[int, int],
        batch_idx: int,
        duration_ms: t.Optional[int],
        num_audits_passed: int = 0,
        num_audits_failed: int = 0,
        execution_stats: t.Optional[QueryExecutionStats] = None,
        auto_restatement_triggers: t.Optional[t.List[t.Any]] = None,
    ) -> None:
        if execution_stats:
            existing = self.captured_stats.get(snapshot.name)
            if existing is not None:
                accumulated_rows = None
                if existing.total_rows_processed is not None or execution_stats.total_rows_processed is not None:
                    accumulated_rows = (existing.total_rows_processed or 0) + (execution_stats.total_rows_processed or 0)
                accumulated_bytes = None
                if existing.total_bytes_processed is not None or execution_stats.total_bytes_processed is not None:
                    accumulated_bytes = (existing.total_bytes_processed or 0) + (execution_stats.total_bytes_processed or 0)
                self.captured_stats[snapshot.name] = QueryExecutionStats(
                    snapshot_id_batch=execution_stats.snapshot_id_batch,
                    total_rows_processed=accumulated_rows,
                    total_bytes_processed=accumulated_bytes,
                )
            else:
                self.captured_stats[snapshot.name] = execution_stats

        super().update_snapshot_evaluation_progress(
            snapshot=snapshot,
            interval=interval,
            batch_idx=batch_idx,
            duration_ms=duration_ms,
            num_audits_passed=num_audits_passed,
            num_audits_failed=num_audits_failed,
            execution_stats=execution_stats,
            auto_restatement_triggers=auto_restatement_triggers,
        )

    def log_failed_models(self, errors: t.List) -> None:
        for error in errors:
            node = error.node
            if isinstance(node, SnapshotId):
                node_name = node.name
            elif hasattr(node, "snapshot_name"):
                node_name = node.snapshot_name
            else:
                continue
            cause = error.__cause__ if error.__cause__ else error
            self.captured_errors[node_name] = str(cause)
        super().log_failed_models(errors)

    def get_error(self, model_name: str) -> t.Optional[str]:
        return self.captured_errors.get(model_name)

    def get_stats(self, model_name: str) -> t.Optional[QueryExecutionStats]:
        return self.captured_stats.get(model_name)

    def clear_stats(self) -> None:
        self.captured_stats.clear()
        self.captured_errors.clear()
