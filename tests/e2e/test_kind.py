"""E2E tests for Phase 2a on kind cluster.

Validates:
1. Worker entrypoint runs inside a K8s pod
2. DAGCTL_TASKS env var is read correctly
3. DAGCTL_RESULT: lines appear in pod logs
4. Result parser can parse actual pod log output
5. Multiple tasks in a batch work correctly
6. Failed tasks produce correct result lines

Prerequisites:
- kind cluster named 'dagctl-test' running
- dagctl-test-worker:latest image loaded into the cluster

Run with: pytest tests/e2e/test_kind.py -v
"""

import json
import subprocess
import time

import pytest

from dagctl._result_parser import parse_results


def _kubectl(*args, timeout=60):
    """Run kubectl command and return stdout."""
    result = subprocess.run(
        ["kubectl", "--context", "kind-dagctl-test", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if result.returncode != 0 and "NotFound" not in result.stderr:
        raise RuntimeError(
            f"kubectl {' '.join(args)} failed:\n{result.stderr}"
        )
    return result.stdout.strip()


def _wait_for_job(job_name, namespace="default", timeout=60):
    """Wait for a K8s Job to complete."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        output = _kubectl(
            "get", "job", job_name, "-n", namespace,
            "-o", "jsonpath={.status.conditions[*].type}",
        )
        conditions = output.split() if output else []
        if "Complete" in conditions:
            return "Complete"
        if "Failed" in conditions:
            return "Failed"
        time.sleep(2)
    raise TimeoutError(f"Job {job_name} did not complete within {timeout}s")


def _get_pod_logs(job_name, namespace="default"):
    """Get logs from the pod created by a Job."""
    pod_name = _kubectl(
        "get", "pods",
        "-l", f"job-name={job_name}",
        "-n", namespace,
        "-o", "jsonpath={.items[0].metadata.name}",
    )
    return _kubectl("logs", pod_name, "-n", namespace)


def _delete_job(job_name, namespace="default"):
    """Delete a job (cleanup)."""
    try:
        _kubectl("delete", "job", job_name, "-n", namespace, "--ignore-not-found")
    except (RuntimeError, subprocess.TimeoutExpired):
        pass


def _create_job(job_name, tasks_json, env_vars=None, namespace="default"):
    """Create a K8s Job with DAGCTL_TASKS."""
    env_list = [
        {"name": "DAGCTL_TASKS", "value": tasks_json},
        {"name": "DAGCTL_ENVIRONMENT", "value": "test"},
        {"name": "DAGCTL_PROJECT_PATH", "value": "/app"},
    ]
    if env_vars:
        for k, v in env_vars.items():
            env_list.append({"name": k, "value": v})

    job_manifest = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": job_name, "namespace": namespace},
        "spec": {
            "backoffLimit": 0,
            "template": {
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [{
                        "name": "worker",
                        "image": "dagctl-test-worker:latest",
                        "imagePullPolicy": "Never",
                        "env": env_list,
                    }],
                },
            },
        },
    }

    manifest_json = json.dumps(job_manifest)
    subprocess.run(
        ["kubectl", "--context", "kind-dagctl-test", "apply", "-f", "-"],
        input=manifest_json,
        capture_output=True,
        text=True,
        check=True,
    )


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def check_kind_available():
    """Skip tests if kind cluster is not available."""
    try:
        result = subprocess.run(
            ["kind", "get", "clusters"],
            capture_output=True, text=True, timeout=10,
        )
        if "dagctl-test" not in result.stdout:
            pytest.skip("kind cluster 'dagctl-test' not running")
    except (FileNotFoundError, subprocess.TimeoutExpired):
        pytest.skip("kind not available")


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestWorkerOnKind:
    def test_single_task_succeeds(self):
        """Single task dispatched to worker pod produces correct result."""
        job_name = "e2e-single-task"
        _delete_job(job_name)

        tasks = json.dumps([{
            "task_id": "task-001",
            "model_fqn": "test_model",
            "interval_start_ms": 0,
            "interval_end_ms": 3600000,
        }])

        _create_job(job_name, tasks)
        status = _wait_for_job(job_name)

        assert status == "Complete", f"Job ended with status: {status}"

        logs = _get_pod_logs(job_name)
        log_lines = logs.split("\n")
        results = parse_results(log_lines)

        assert "task-001" in results
        assert results["task-001"].status == "succeeded"
        assert results["task-001"].duration_ms is not None
        assert results["task-001"].rows_processed == 42

        _delete_job(job_name)

    def test_batch_multiple_tasks(self):
        """Multiple tasks in one pod all produce results."""
        job_name = "e2e-batch"
        _delete_job(job_name)

        tasks = json.dumps([
            {
                "task_id": f"batch-{i:03d}",
                "model_fqn": "batch_model",
                "interval_start_ms": i * 3600000,
                "interval_end_ms": (i + 1) * 3600000,
            }
            for i in range(5)
        ])

        _create_job(job_name, tasks)
        status = _wait_for_job(job_name)

        assert status == "Complete"

        logs = _get_pod_logs(job_name)
        results = parse_results(logs.split("\n"))

        assert len(results) == 5
        for i in range(5):
            tid = f"batch-{i:03d}"
            assert tid in results, f"Missing result for {tid}"
            assert results[tid].status == "succeeded"

        _delete_job(job_name)

    def test_failed_task_produces_result(self):
        """A failing task still produces a DAGCTL_RESULT line with status=failed."""
        job_name = "e2e-failure"
        _delete_job(job_name)

        tasks = json.dumps([{
            "task_id": "fail-001",
            "model_fqn": "failing_model",
            "interval_start_ms": 0,
            "interval_end_ms": 3600000,
        }])

        _create_job(job_name, tasks, env_vars={"DAGCTL_TEST_FAIL_ATTEMPT": "0"})
        status = _wait_for_job(job_name)

        assert status == "Failed"

        logs = _get_pod_logs(job_name)
        results = parse_results(logs.split("\n"))

        assert "fail-001" in results
        assert results["fail-001"].status == "failed"
        assert "Simulated failure" in results["fail-001"].error_message

        _delete_job(job_name)

    def test_empty_task_list(self):
        """Empty task list exits successfully with no result lines."""
        job_name = "e2e-empty"
        _delete_job(job_name)

        _create_job(job_name, "[]")
        status = _wait_for_job(job_name)

        assert status == "Complete"

        logs = _get_pod_logs(job_name)
        results = parse_results(logs.split("\n") if logs else [])

        assert len(results) == 0

        _delete_job(job_name)

    def test_result_parser_round_trip(self):
        """Results written by worker can be parsed back to TaskResult objects."""
        job_name = "e2e-roundtrip"
        _delete_job(job_name)

        tasks = json.dumps([
            {
                "task_id": "rt-success",
                "model_fqn": "model_a",
                "interval_start_ms": 0,
                "interval_end_ms": 1000,
            },
            {
                "task_id": "rt-fail",
                "model_fqn": "model_b",
                "interval_start_ms": 0,
                "interval_end_ms": 1000,
            },
        ])

        _create_job(
            job_name, tasks,
            env_vars={"DAGCTL_TEST_FAIL_ATTEMPT": "0"},
        )
        status = _wait_for_job(job_name)

        logs = _get_pod_logs(job_name)
        results = parse_results(logs.split("\n"))

        # model_a succeeds (attempt 0, fail_attempt=0 only triggers on first call per model)
        # Actually both model_a and model_b will fail on attempt 0
        # because the counter is per model_fqn
        assert "rt-success" in results
        assert "rt-fail" in results

        # Both should have valid task_ids matching input
        for tid in ["rt-success", "rt-fail"]:
            assert results[tid].task_id == tid

        _delete_job(job_name)
