"""Tests for worker module."""

import json
import sys

import pytest

from dagctl._result_parser import parse_results
from dagctl.models import DAGInfo, IntervalTask, TaskResult, TaskState
from dagctl.worker import run_worker


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class MockExecutor:
    def __init__(self, default_status="succeeded", fail_models=None):
        self._default_status = default_status
        self._fail_models = fail_models or set()

    def check_intervals(self, project_path, environment):
        return []

    def execute(self, task, project_path, environment):
        if task.model_fqn in self._fail_models:
            return TaskResult(
                task_id=task.task_id,
                status="failed",
                error_message=f"{task.model_fqn} failed",
            )
        return TaskResult(
            task_id=task.task_id,
            status=self._default_status,
            duration_ms=100,
            rows_processed=50,
        )

    def get_dag(self, project_path, environment):
        return DAGInfo(models=(), edges=())


class RaisingExecutor:
    def check_intervals(self, project_path, environment):
        return []

    def execute(self, task, project_path, environment):
        raise RuntimeError("executor crashed")

    def get_dag(self, project_path, environment):
        return DAGInfo(models=(), edges=())


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestRunWorker:
    def test_emits_result_lines(self, capsys):
        tasks_json = json.dumps([
            {
                "task_id": "t1",
                "model_fqn": "model_a",
                "interval_start_ms": 0,
                "interval_end_ms": 1000,
            },
            {
                "task_id": "t2",
                "model_fqn": "model_b",
                "interval_start_ms": 0,
                "interval_end_ms": 1000,
            },
        ])

        executor = MockExecutor()
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json=tasks_json,
        )

        assert exit_code == 0
        captured = capsys.readouterr()
        lines = captured.out.strip().split("\n")
        results = parse_results(lines)
        assert len(results) == 2
        assert results["t1"].status == "succeeded"
        assert results["t2"].status == "succeeded"

    def test_failed_task_exit_code_1(self, capsys):
        tasks_json = json.dumps([
            {
                "task_id": "t1",
                "model_fqn": "model_a",
                "interval_start_ms": 0,
                "interval_end_ms": 1000,
            },
        ])

        executor = MockExecutor(fail_models={"model_a"})
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json=tasks_json,
        )

        assert exit_code == 1
        captured = capsys.readouterr()
        results = parse_results(captured.out.strip().split("\n"))
        assert results["t1"].status == "failed"
        assert "model_a failed" in results["t1"].error_message

    def test_missing_tasks_json(self, monkeypatch):
        monkeypatch.delenv("DAGCTL_TASKS", raising=False)
        executor = MockExecutor()
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json=None,
        )
        assert exit_code == 1

    def test_malformed_json(self, capsys):
        executor = MockExecutor()
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json="not valid json {{{",
        )
        assert exit_code == 1
        captured = capsys.readouterr()
        assert "invalid JSON" in captured.err

    def test_empty_task_list(self, capsys):
        executor = MockExecutor()
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json="[]",
        )
        assert exit_code == 0
        captured = capsys.readouterr()
        assert captured.out.strip() == ""

    def test_executor_exception_caught(self, capsys):
        tasks_json = json.dumps([
            {
                "task_id": "t1",
                "model_fqn": "model_a",
                "interval_start_ms": 0,
                "interval_end_ms": 1000,
            },
        ])

        executor = RaisingExecutor()
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json=tasks_json,
        )

        assert exit_code == 1
        captured = capsys.readouterr()
        results = parse_results(captured.out.strip().split("\n"))
        assert results["t1"].status == "failed"
        assert "executor crashed" in results["t1"].error_message

    def test_non_array_json(self, capsys):
        executor = MockExecutor()
        exit_code = run_worker(
            executor=executor,
            project_path=".",
            environment="dev",
            tasks_json='{"task_id": "t1"}',
        )
        assert exit_code == 1
        captured = capsys.readouterr()
        assert "JSON array" in captured.err
