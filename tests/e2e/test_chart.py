"""End-to-end: the Helm chart runs a real SQLMesh project on a real cluster.

Installs the chart from this repository into a disposable cluster and drives a
small SQLMesh project (tests/e2e/project) through it, with Postgres as both
the warehouse and the SQLMesh state store. Nothing is mocked: the scheduler
pod plans from state, creates Kubernetes Jobs under the chart's service
accounts, and the workers run the models.

The scenario is one story told in order, so the tests depend on each other:

1. install before any plan exists: the scheduler waits, without crashing
2. turn on the chart's apply Job, which creates the environment unfilled,
   with one model set to sleep and one set to fail
3. restart the scheduler while the sleeping model's Job is running
4. everything that can run does, in dependency order, exactly once
5. the failing model reports the database error, blocks what depends on it,
   and is backed off instead of being retried on every cycle
6. clearing the failure lets the rest finish, after which nothing is dispatched
7. the janitor CronJob and the status and logs commands work in the cluster
8. a second image, with a changed and an added model, is deployed while a
   Job is running: its changes are applied, nothing is run twice

Requires a disposable cluster and the project image loaded into it:

    make e2e-up e2e-images test-e2e-chart

or set DAGCTL_E2E_KUBECONFIG (and optionally DAGCTL_E2E_IMAGE and
DAGCTL_E2E_IMAGE_V2) yourself. The test only ever talks to the cluster in
that kubeconfig file.
"""

import json
import os
import shutil
import subprocess
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import pytest

KUBECONFIG = os.environ.get("DAGCTL_E2E_KUBECONFIG", "")
IMAGE = os.environ.get("DAGCTL_E2E_IMAGE", "dagctl-e2e-project:e2e")
IMAGE_V2 = os.environ.get("DAGCTL_E2E_IMAGE_V2", "dagctl-e2e-project:e2e-v2")
NAMESPACE = os.environ.get("DAGCTL_E2E_NAMESPACE", "dagctl-e2e")
RELEASE = "demo"
SCHEDULER = f"deploy/{RELEASE}-dagctl"

HERE = Path(__file__).parent
CHART = HERE.parent.parent / "charts" / "dagctl"

SLOW_SECONDS = 45

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.timeout(900),
    pytest.mark.skipif(
        not KUBECONFIG, reason="set DAGCTL_E2E_KUBECONFIG to a disposable cluster's kubeconfig"
    ),
    pytest.mark.skipif(
        shutil.which("kubectl") is None or shutil.which("helm") is None,
        reason="kubectl and helm are required",
    ),
]


# ---------------------------------------------------------------------------
# Cluster helpers
# ---------------------------------------------------------------------------


def _run(cmd: list[str], *, check: bool = True, timeout: int = 180, stdin: str | None = None):
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, input=stdin)
    if check and result.returncode != 0:
        raise AssertionError(
            f"{' '.join(cmd[:6])} ... failed ({result.returncode}):\n"
            f"{result.stdout[-2000:]}\n{result.stderr[-2000:]}"
        )
    return result


def kubectl(*args: str, namespaced: bool = True, **kwargs) -> str:
    cmd = ["kubectl", "--kubeconfig", KUBECONFIG]
    if namespaced:
        cmd += ["-n", NAMESPACE]
    return _run(cmd + list(args), **kwargs).stdout


def helm(*args: str, **kwargs) -> str:
    return _run(
        ["helm", "--kubeconfig", KUBECONFIG, "-n", NAMESPACE, *args], **kwargs
    ).stdout


def psql(sql: str) -> list[list[str]]:
    out = kubectl(
        "exec", "deploy/postgres", "--",
        "psql", "-U", "dagctl", "-d", "dagctl", "-v", "ON_ERROR_STOP=1", "-At", "-F", "|",
        "-c", sql,
    )
    return [line.split("|") for line in out.splitlines() if line]


def scalar(sql: str) -> int:
    return int(psql(sql)[0][0])


def set_setting(key: str, num: int) -> None:
    psql(
        f"INSERT INTO e2e_ctl.settings VALUES ('{key}', {int(num)}) "
        "ON CONFLICT (key) DO UPDATE SET num = EXCLUDED.num"
    )


def wait_for(predicate, *, timeout: float, what: str, interval: float = 2.0):
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except AssertionError as exc:  # a kubectl/psql call that is not ready yet
            last_error = exc
        time.sleep(interval)
    detail = f" (last error: {last_error})" if last_error else ""
    raise AssertionError(
        f"timed out after {timeout:.0f}s waiting for {what}{detail}\n{_diagnostics()}"
    )


def _diagnostics() -> str:
    parts = []
    for title, args in (
        ("pods", ["get", "pods", "-o", "wide"]),
        ("jobs", ["get", "jobs"]),
        ("scheduler log tail", ["logs", SCHEDULER, "--tail=40"]),
    ):
        try:
            parts.append(f"--- {title}\n{kubectl(*args, check=False)[-3000:]}")
        except Exception as exc:  # diagnostics must never mask the real failure
            parts.append(f"--- {title}: unavailable ({exc})")
    return "\n".join(parts)


def _short(model_fqn: str) -> str:
    return model_fqn.split(".")[-1].strip('"')


def _parse_time(value: str | None) -> float | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def worker_jobs() -> list[dict]:
    """Every Job the scheduler created, with the work it carried and how it ended."""
    raw = json.loads(
        kubectl("get", "jobs", "-l", "app.kubernetes.io/managed-by=dagctl", "-o", "json")
    )
    jobs = []
    for item in raw["items"]:
        status = item.get("status") or {}
        conditions = {
            c["type"]: c for c in status.get("conditions", []) if c.get("status") == "True"
        }
        env = {
            e["name"]: e.get("value")
            for e in item["spec"]["template"]["spec"]["containers"][0].get("env", [])
        }
        tasks = json.loads(env.get("DAGCTL_TASKS") or "[]")
        if "Complete" in conditions:
            state, ended = "succeeded", status.get("completionTime")
        elif "Failed" in conditions:
            state, ended = "failed", conditions["Failed"].get("lastTransitionTime")
        else:
            state, ended = "active", None
        jobs.append(
            {
                "name": item["metadata"]["name"],
                "uid": item["metadata"]["uid"],
                "created": _parse_time(item["metadata"]["creationTimestamp"]),
                "model": _short(item["metadata"]["annotations"].get("dagctl.io/model-fqn", "")),
                "intervals": [(t["interval_start_ms"], t["interval_end_ms"]) for t in tasks],
                "state": state,
                "started": _parse_time(status.get("startTime")),
                "ended": _parse_time(ended),
                "service_account": item["spec"]["template"]["spec"].get("serviceAccountName"),
            }
        )
    return sorted(jobs, key=lambda j: j["created"])


def scheduler_events() -> list[dict]:
    """Events printed by the current scheduler pod (one JSON object per line)."""
    out = kubectl("logs", SCHEDULER, "--tail=-1", check=False)
    events = []
    for line in out.splitlines():
        if line.startswith("{"):
            try:
                events.append(json.loads(line))
            except ValueError:
                continue
    return events


def scheduler_pods() -> list[dict]:
    raw = json.loads(
        kubectl("get", "pods", "-l", "app.kubernetes.io/component=scheduler", "-o", "json")
    )
    return raw["items"]


# ---------------------------------------------------------------------------
# Setup: clean namespace, Postgres, first plan, chart install
# ---------------------------------------------------------------------------


def apply_jobs() -> list[dict]:
    raw = json.loads(
        kubectl("get", "jobs", "-l", "app.kubernetes.io/component=apply", "-o", "json")
    )
    return sorted(raw["items"], key=lambda j: j["metadata"]["creationTimestamp"])


def _wait_for_apply_job(not_named: set[str] = frozenset()) -> tuple[str, str]:
    """Wait for the release's (new) apply Job to finish; return its name and log."""

    def finished():
        for job in apply_jobs():
            name = job["metadata"]["name"]
            if name in not_named:
                continue
            conditions = {
                c["type"] for c in (job.get("status") or {}).get("conditions", [])
                if c.get("status") == "True"
            }
            if "Failed" in conditions:
                logs = kubectl("logs", f"job/{name}", "--tail=80", check=False)
                raise RuntimeError(f"apply Job {name} failed:\n{logs}")
            if "Complete" in conditions:
                return name
        return None

    name = wait_for(finished, timeout=420, what="the apply Job to complete")
    return name, kubectl("logs", f"job/{name}", "--tail=-1", check=False)


@pytest.fixture(scope="module")
def release():
    repository, _, tag = IMAGE.rpartition(":")

    kubectl("delete", "namespace", NAMESPACE, "--ignore-not-found", "--wait=true",
            namespaced=False, timeout=300)
    kubectl("create", "namespace", NAMESPACE, namespaced=False)
    kubectl("apply", "-f", str(HERE / "manifests" / "postgres.yaml"))
    kubectl("rollout", "status", "deploy/postgres", "--timeout=240s", timeout=300)
    wait_for(lambda: psql("SELECT 1") == [["1"]], timeout=60, what="Postgres to accept queries")

    psql("CREATE SCHEMA e2e_ctl")
    psql("CREATE TABLE e2e_ctl.settings (key TEXT PRIMARY KEY, num INT NOT NULL)")
    psql("CREATE TABLE e2e_ctl.runs (model TEXT NOT NULL, at TIMESTAMPTZ NOT NULL DEFAULT now())")
    set_setting("slow_seconds", SLOW_SECONDS)
    set_setting("fail", 1)

    helm(
        "install", RELEASE, str(CHART),
        "-f", str(HERE / "values.yaml"),
        "--set-string", f"image.repository={repository}",
        "--set-string", f"image.tag={tag}",
        timeout=300,
    )
    yield {"installed_at": time.time()}

    if not os.environ.get("DAGCTL_E2E_KEEP"):
        helm("uninstall", RELEASE, check=False)


# ---------------------------------------------------------------------------
# The scenario
# ---------------------------------------------------------------------------


def _slow_job() -> dict | None:
    """The most recent Job for the sleeping model."""
    jobs = [j for j in worker_jobs() if j["model"] == "slow"]
    return jobs[-1] if jobs else None


def _slow_runs() -> int:
    """How many times the sleeping model has really been executed (it records
    each run itself)."""
    return scalar("SELECT count(*) FROM e2e_ctl.runs WHERE model = 'slow'")


def test_scheduler_waits_calmly_while_the_environment_does_not_exist(release):
    def waiting():
        return next(
            (
                e for e in scheduler_events()
                if e["event_type"] == "run.phase_changed"
                and (e.get("data") or {}).get("phase") == "waiting_for_environment"
            ),
            None,
        )

    event = wait_for(waiting, timeout=240, what="the scheduler to report it is waiting")
    assert "does not exist" in event["data"]["status"]

    time.sleep(15)  # a couple more polls: still waiting, still not restarted
    (pod,) = scheduler_pods()
    assert pod["status"]["phase"] == "Running"
    assert pod["status"]["containerStatuses"][0]["restartCount"] == 0
    assert worker_jobs() == []


def test_scheduler_dispatches_real_work_once_the_apply_job_has_created_the_environment(
    release,
):
    helm(
        "upgrade", RELEASE, str(CHART), "--reuse-values",
        "--set", "apply.enabled=true", "--set", "apply.skipBackfill=true",
        timeout=300,
    )
    name, logs = _wait_for_apply_job()
    release["first_apply_job"] = name
    assert "Applied to 'prod': 10 added, 0 modified, 0 removed." in logs

    (pod,) = scheduler_pods()
    assert pod["status"]["containerStatuses"][0]["restartCount"] == 0, (
        "turning the apply Job on must not restart the scheduler"
    )

    slow = wait_for(
        lambda: (j := _slow_job()) and j["state"] == "active" and j,
        timeout=240,
        what="the sleeping model's Job to start",
    )

    assert slow["service_account"] == f"{RELEASE}-dagctl-worker"
    (pod,) = scheduler_pods()
    assert pod["spec"]["serviceAccountName"] == f"{RELEASE}-dagctl"


def test_rollout_leaves_the_running_job_alone_and_the_new_scheduler_waits_for_it(release):
    slow = _slow_job()
    assert slow and slow["state"] == "active", "the sleeping Job should still be running"
    old_pod = scheduler_pods()[0]["metadata"]["name"]

    kubectl("rollout", "restart", SCHEDULER)
    restarted_at = time.time()
    kubectl("rollout", "status", SCHEDULER, "--timeout=180s", timeout=240)

    (new_pod,) = scheduler_pods()
    assert new_pod["metadata"]["name"] != old_pod

    after = _slow_job()
    assert after is not None, "the rollout deleted the running Job"
    assert after["uid"] == slow["uid"], "the running Job was replaced"

    def draining():
        return next(
            (
                e for e in scheduler_events()
                if e["event_type"] == "run.phase_changed"
                and (e.get("data") or {}).get("phase") == "draining"
            ),
            None,
        )

    event = wait_for(draining, timeout=90, what="the new scheduler to report it is waiting")
    assert event["data"]["summary"]["jobs_running"] >= 1

    # While the old Job is still running the new scheduler must not start anything.
    current = _slow_job()
    if current["state"] == "active":
        started_since = [j for j in worker_jobs() if j["created"] > restarted_at + 1]
        assert started_since == [], (
            f"new work was started while a Job from before the restart was running: "
            f"{[j['name'] for j in started_since]}"
        )

    wait_for(
        lambda: _slow_job()["state"] == "succeeded",
        timeout=SLOW_SECONDS + 120,
        what="the sleeping Job to finish",
    )
    assert _slow_runs() == 1, "the model ran more than once across the restart"


def test_everything_that_can_run_is_filled_correctly(release):
    def filled():
        days = scalar("SELECT count(*) FROM e2e.events_daily")
        return (
            days >= 2  # three if the test runs across midnight UTC
            and psql("SELECT days FROM e2e.summary") == [[str(days)]]
            and scalar("SELECT count(*) FROM e2e.slow") == 1
            and scalar("SELECT count(*) FROM e2e.user_latest") == 3
            and scalar("SELECT count(*) FROM e2e.py_numbers") == 5
        )

    wait_for(filled, timeout=420, what="all models except the failing one to be filled")

    # Hourly table: one row per minute, contiguous, starting at midnight three
    # days ago and reaching at least the end of yesterday.
    rows, first, last, expected = psql(
        "SELECT count(*), min(minute_ts), max(minute_ts), "
        "(extract(epoch FROM max(minute_ts) - min(minute_ts)) / 60 + 1)::bigint "
        "FROM e2e.events_hourly"
    )[0]
    assert int(rows) == int(expected), "gaps or duplicates in the hourly table"
    assert int(rows) % 60 == 0
    assert scalar(
        "SELECT count(*) FROM e2e.events_hourly "
        "WHERE minute_ts < date_trunc('day', now() AT TIME ZONE 'utc') - interval '3 days'"
    ) == 0
    assert first.endswith("00:00:00")

    # Daily table, read through a view: a day has all 1440 minutes only if its
    # 24 hourly intervals were filled before the daily interval ran.
    daily = psql("SELECT minutes FROM e2e.events_daily ORDER BY day_ts")
    assert len(daily) >= 2 and all(row == ["1440"] for row in daily), daily
    assert psql("SELECT days, minutes FROM e2e.summary") == [
        [str(len(daily)), str(1440 * len(daily))]
    ]
    assert scalar("SELECT count(*) FROM e2e.users") == 3
    assert scalar("SELECT sum(squared) FROM e2e.py_numbers") == 30


def test_failing_model_reports_the_database_error_and_blocks_its_dependents(release):
    def failure_event():
        return next(
            (
                e for e in scheduler_events()
                if e["event_type"] == "task.failed" and _short(e.get("model_fqn") or "") == "flaky"
            ),
            None,
        )

    event = wait_for(failure_event, timeout=180, what="the failing model's failure event")
    assert "division by zero" in event["data"]["error_message"]

    jobs = worker_jobs()
    flaky = [j for j in jobs if j["model"] == "flaky"]
    assert flaky and all(j["state"] in ("failed", "active") for j in flaky)
    assert [j for j in jobs if j["model"] == "after_flaky"] == [], (
        "a model ran although the model it reads from had failed"
    )
    assert scalar("SELECT count(*) FROM e2e.flaky") == 0
    assert scalar("SELECT count(*) FROM e2e.after_flaky") == 0


def test_failing_model_is_backed_off_not_retried_every_cycle(release):
    def deferred():
        return next(
            (
                e for e in scheduler_events()
                if e["event_type"] == "task.deferred"
                and _short(e.get("model_fqn") or "") == "flaky"
            ),
            None,
        )

    event = wait_for(deferred, timeout=120, what="the failing model to be backed off")
    assert "next attempt after" in event["data"]["error_message"]

    # values.yaml: poll every 10s, back off 20s then 40s. Over 45s, retrying on
    # every poll would start about eight Jobs (two attempts per run); backing
    # off allows at most two runs.
    before = len([j for j in worker_jobs() if j["model"] == "flaky"])
    time.sleep(45)
    after = len([j for j in worker_jobs() if j["model"] == "flaky"])
    assert after - before <= 4, f"{after - before} more Jobs for a model that keeps failing"


def _assert_no_interval_ran_twice(jobs: list[dict]) -> None:
    """No stretch of time of any model was completed by two Jobs, or worked on
    by two Jobs at once. Ranges are compared by overlap: one Job's task can
    cover several intervals that another Job's tasks cover one by one."""
    by_model: dict[str, list[tuple[int, int, dict]]] = defaultdict(list)
    for job in jobs:
        for start, end in job["intervals"]:
            by_model[job["model"]].append((start, end, job))

    for model, ranges in by_model.items():
        for i, (start_a, end_a, job_a) in enumerate(ranges):
            for start_b, end_b, job_b in ranges[i + 1:]:
                if job_a is job_b or start_a >= end_b or start_b >= end_a:
                    continue
                both = f"{job_a['name']} and {job_b['name']}"
                assert not (job_a["state"] == job_b["state"] == "succeeded"), (
                    f"{model}: the same time range was completed by {both}"
                )
                if job_a["started"] is None or job_b["started"] is None:
                    continue
                first, second = sorted((job_a, job_b), key=lambda j: j["started"])
                first_end = first["ended"] if first["ended"] is not None else float("inf")
                assert second["started"] >= first_end, (
                    f"{model}: {both} worked on the same time range at the same time"
                )


def test_no_interval_ran_twice_or_in_two_jobs_at_once(release):
    jobs = worker_jobs()
    assert len(jobs) >= 8
    _assert_no_interval_ran_twice(jobs)


def test_recovers_once_the_failure_is_fixed_and_then_goes_quiet(release):
    set_setting("fail", 0)

    wait_for(
        lambda: scalar("SELECT count(*) FROM e2e.flaky") == 1
        and scalar("SELECT count(*) FROM e2e.after_flaky") == 1,
        timeout=300,
        what="the fixed model and its dependent to be filled",
    )

    def last_run_completed():
        runs = [e for e in scheduler_events() if e["event_type"] == "run.completed"]
        return runs and runs[-1]["data"]["status"] == "completed"

    wait_for(last_run_completed, timeout=120, what="a run that completes cleanly")

    # With nothing left to do the scheduler must stop dispatching. (Work for a
    # brand-new interval may appear if the clock passes the top of the hour.)
    before = worker_jobs()
    time.sleep(45)
    after = worker_jobs()
    done_before = {
        (j["model"], *iv) for j in before if j["state"] == "succeeded" for iv in j["intervals"]
    }
    for job in after[len(before):]:
        repeated = [iv for iv in job["intervals"] if (job["model"], *iv) in done_before]
        assert not repeated, f"{job['name']} re-ran completed work for {job['model']}: {repeated}"

    _assert_no_interval_ran_twice(after)


def test_janitor_cronjob_runs_to_completion(release):
    kubectl("create", "job", "e2e-janitor", f"--from=cronjob/{RELEASE}-dagctl-janitor")
    result = _run(
        [
            "kubectl", "--kubeconfig", KUBECONFIG, "-n", NAMESPACE, "wait",
            "--for=condition=complete", "job/e2e-janitor", "--timeout=240s",
        ],
        check=False,
        timeout=300,
    )
    logs = kubectl("logs", "job/e2e-janitor", "--tail=30", check=False)
    assert result.returncode == 0, f"janitor did not complete:\n{logs}"
    assert "Janitor finished." in logs


def test_status_and_logs_commands_work_inside_the_scheduler_pod_without_flags(release):
    out = kubectl("exec", SCHEDULER, "--", "dagctl", "status", "--output", "json")
    status = json.loads(out[out.index("{"):])

    assert status["run_id"]
    assert status["summary"].get("succeeded", 0) >= 1

    logs = kubectl("exec", SCHEDULER, "--", "dagctl", "logs", "--latest")
    assert "DAGCTL_RESULT:" in logs, "worker pod logs were not retrieved"


def test_new_image_deployed_while_a_job_is_running_is_applied_without_running_anything_twice(
    release,
):
    repository, _, tag = IMAGE_V2.rpartition(":")

    # Put work in flight: the sleeping model becomes due again (its intervals
    # are removed from SQLMesh's record) and its Job holds on for a while.
    runs_before = _slow_runs()
    previous_slow_job = _slow_job()["name"]
    set_setting("slow_seconds", 30)
    psql("DELETE FROM sqlmesh._intervals WHERE name LIKE '%\"slow\"'")
    wait_for(
        lambda: (j := _slow_job())["name"] != previous_slow_job and j["state"] == "active",
        timeout=240,
        what="the sleeping model's Job to start again",
    )
    in_flight = _slow_job()
    jobs_before = worker_jobs()

    helm(
        "upgrade", RELEASE, str(CHART), "--reuse-values",
        "--set-string", f"image.repository={repository}",
        "--set-string", f"image.tag={tag}",
        "--set", "apply.skipBackfill=false",
        timeout=300,
    )
    name, logs = _wait_for_apply_job(not_named={release["first_apply_job"]})
    assert "Applied to 'prod': 1 added, 1 modified, 0 removed." in logs
    assert [j["metadata"]["name"] for j in apply_jobs()] == [name], (
        "the previous image's apply Job should have been removed"
    )

    # The changed model has its new column, the added model exists and is filled.
    days = scalar("SELECT count(*) FROM e2e.events_daily")
    assert psql("SELECT days, minutes, label FROM e2e.summary") == [
        [str(days), str(1440 * days), "v2"]
    ]
    assert psql("SELECT days_times_ten FROM e2e.added_in_v2") == [[str(days * 10)]]

    kubectl("rollout", "status", SCHEDULER, "--timeout=180s", timeout=240)
    (pod,) = scheduler_pods()
    assert pod["spec"]["containers"][0]["image"] == IMAGE_V2

    # The Job that was running through the apply and the scheduler's restart
    # finished, and its model ran exactly once more: not also by the apply,
    # and not again by the new scheduler.
    wait_for(
        lambda: next(j for j in worker_jobs() if j["name"] == in_flight["name"])["state"]
        == "succeeded",
        timeout=180,
        what="the Job that was in flight to finish",
    )
    time.sleep(40)  # a few cycles of the new scheduler against the new environment
    assert _slow_runs() == runs_before + 1

    statuses = [
        e["data"]["status"] for e in scheduler_events() if e["event_type"] == "run.completed"
    ]
    assert "failed" not in statuses and "deadlocked" not in statuses, statuses

    done_before = {
        (j["model"], *iv)
        for j in jobs_before if j["state"] == "succeeded" for iv in j["intervals"]
    }
    for job in worker_jobs()[len(jobs_before):]:
        if job["model"] in ("summary", "added_in_v2"):
            continue  # new versions: theirs to fill if the plan left anything
        repeated = [iv for iv in job["intervals"] if (job["model"], *iv) in done_before]
        assert not repeated, f"{job['name']} re-ran completed work for {job['model']}"

    # (The sleeping model was made due a second time on purpose, above; its
    # run counter is the check for it.)
    _assert_no_interval_ran_twice([j for j in worker_jobs() if j["model"] != "slow"])
    assert scalar("SELECT count(*) FROM e2e.events_hourly") % 60 == 0
    daily = psql("SELECT minutes FROM e2e.events_daily ORDER BY day_ts")
    assert all(row == ["1440"] for row in daily), daily


def test_kubernetes_never_had_to_restart_the_scheduler(release):
    (pod,) = scheduler_pods()
    statuses = pod["status"]["containerStatuses"]

    assert pod["status"]["phase"] == "Running"
    assert [s["restartCount"] for s in statuses] == [0]
