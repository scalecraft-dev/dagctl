# dagctl executor

Interval-aware pipeline executor for data platforms.

dagctl decomposes a SQLMesh project's DAG into per-model, per-interval tasks,
tracks each task in a local state database, and runs them in dependency order —
in-process for local development, or fanned out to Kubernetes Jobs for
production. It handles retries, stale-task recovery, and crash resume.

Engine support is pluggable via an executor plugin system. SQLMesh is the
reference executor (`dagctl-sqlmesh`).

## How It Works

```
dagctl run --environment dev
   │
   ├─ executor.check_intervals()   → finds every model interval that is missing
   │                                  for the target environment
   ├─ scheduler.store_run()        → writes the task graph to .dagctl/state.db
   └─ runner loop                  → executes runnable tasks (deps satisfied)
        ├─ in-process dispatch     → runs each task in this process (default)
        └─ k8s dispatch            → submits a Kubernetes Job per task batch
```

Each task is one model over one time interval. The scheduler only releases a
task once its upstream tasks have succeeded, so the DAG is respected across the
whole run. State lives in SQLite at `{project}/.dagctl/state.db` — this is
dagctl's own bookkeeping and is independent of SQLMesh's own state backend.

## Installation

```bash
# CLI + SQLMesh executor, from a checkout of this repository
# (the executor is not yet released to PyPI)
pip install -e . -e ./sqlmesh

# Optional extras
pip install 'dagctl[k8s]'     # Kubernetes dispatch
```

The SQLMesh executor registers itself through the `dagctl.executors` entry
point, so `dagctl run` auto-detects it. Confirm what's installed:

```bash
python -c "import importlib.metadata as m; \
  print([e.name for e in m.entry_points(group='dagctl.executors')])"
# ['sqlmesh']
```

## Quick Start

From the root of a SQLMesh project:

```bash
# 1. See what intervals are missing (no execution)
dagctl run --environment dev --dry-run

# 2. Run a single cycle and exit
dagctl run --environment dev --once

# 3. Inspect the most recent run
dagctl status

# 4. Pull logs for a run or task
dagctl logs --latest
```

Without `--once`, `dagctl run` stays resident and re-checks for missing
intervals every `poll_interval_seconds` (default 60).

## Commands

### `dagctl run`

Run missing pipeline intervals.

| Flag | Default | Description |
|------|---------|-------------|
| `--project-path PATH` | `.` | SQLMesh project directory. |
| `--environment NAME` | *(required)* | Target environment (e.g. `prod`, `dev`). |
| `--once` | off | Run a single cycle then exit. |
| `--dry-run` | off | Show what would run, grouped by model, without executing. |
| `--executor NAME` | auto | Executor plugin. Auto-detected when only one is installed. |
| `--poll-interval N` | `60` | Seconds between cycles in continuous mode. |
| `--state-db PATH` | `{project}/.dagctl/state.db` | SQLite state database path. |
| `--output {console,json}` | auto | Output format (console for a TTY, json for pipes). |
| `--dispatch {in-process,k8s}` | `in-process` | Where tasks execute. |
| `--k8s-namespace NAME` | — | Namespace for worker Jobs (k8s dispatch). |
| `--k8s-image IMAGE` | — | Container image for worker pods (k8s dispatch). |
| `--k8s-service-account NAME` | — | ServiceAccount for worker pods (k8s dispatch). |
| `--max-concurrent-jobs N` | `4` | Max Jobs in flight simultaneously (k8s dispatch). |
| `--leader-election` | off | Enable Lease-based leader election (multi-replica daemon). |
| `--health-port N` | `8080` | Port for `/healthz` and `/readyz`. |

### `dagctl status`

Show execution state from the most recent run.

```bash
dagctl status
dagctl status --output json
dagctl status --state-db /path/to/state.db
```

### `dagctl logs`

Retrieve logs for a run or task. `TARGET` may be a `run_id` (all tasks) or a
`task_id` (one task). For k8s-dispatched tasks this fetches pod logs from the
cluster; for in-process tasks it shows recorded state.

```bash
dagctl logs --latest
dagctl logs <run_id>
dagctl logs <task_id> --namespace dagctl-workers
```

### `dagctl apply`

Make an environment match the project, without prompting. See
[Applying changes](#applying-changes).

```bash
dagctl apply --environment prod
dagctl apply --environment prod --skip-backfill   # make changes live empty; the scheduler fills them
dagctl apply --environment prod --skip-tests
```

### `dagctl janitor`

Remove expired environments and the tables nothing references any more. See
[Cleanup](#cleanup-janitor).

```bash
dagctl janitor --project-path .
```

### `dagctl worker`

The entrypoint executed inside a Kubernetes Job pod. It reads tasks from the
`DAGCTL_TASKS` environment variable. You normally never call this directly, but
it is useful for debugging a single task locally:

```bash
DAGCTL_TASKS='[{"task_id":"t1","model_fqn":"db.my_model","interval_start_ms":0,"interval_end_ms":1}]' \
  dagctl worker --environment dev --project-path .
```

## Project Configuration (`dagctl.yaml`)

Drop a `dagctl.yaml` in the project root to set defaults. CLI flags always
override file values. Unrecognized keys are logged as warnings.

```yaml
# Dispatch mode: "in-process" (default) or "k8s"
scheduler_id: my-project-prod   # optional; identifies this scheduler's Jobs
dispatch: in-process

execution:
  max_retries: 3              # retry attempts per failed task
  poll_interval_seconds: 60   # delay between cycles in continuous mode
  heartbeat_interval_seconds: 30
  failure_backoff_seconds: 300        # daemon: wait before planning failed work again
  failure_backoff_max_seconds: 3600   # the wait doubles per failed run, up to this
  history_retention_days: 30          # task history kept in the state database

k8s:
  namespace: dagctl-workers
  image: my-registry/dagctl-worker:latest
  service_account: dagctl-worker
  cpu_request: "500m"
  memory_request: "1Gi"
  cpu_limit: "2"
  memory_limit: "4Gi"
  active_deadline_seconds: 14400
  ttl_seconds_after_finished: 86400
  max_concurrent_jobs: 4
  batch_size_limit: 24
  worker_env:                 # extra env injected into worker pods
    - name: SNOWFLAKE_ACCOUNT
      value: "abc123.us-east-1"

  # Worker pod template (all optional). Values are Kubernetes pod-spec
  # fragments, written exactly as you would in a manifest.
  worker_env_from:
    - secretRef:
        name: warehouse-credentials
  pod_labels:
    team: data-platform
  pod_annotations:
    cluster-autoscaler.kubernetes.io/safe-to-evict: "false"
  node_selector:
    workload: batch
  tolerations:
    - key: batch
      operator: Exists
      effect: NoSchedule
  affinity: {}
  volumes:
    - name: project
      emptyDir: {}
  volume_mounts:
    - name: project
      mountPath: /app/project
  init_containers: []         # e.g. a git-sync container that fills a volume
  image_pull_secrets:
    - registry-credentials
  image_pull_policy: IfNotPresent
  pod_security_context:
    runAsNonRoot: true
  container_security_context:
    allowPrivilegeEscalation: false

leader_election:              # for a multi-replica daemon
  enabled: false
  lease_name: dagctl-daemon-leader
  lease_duration: 30
  renew_deadline: 20
  retry_period: 5

health:
  port: 8080
  # /healthz fails after this long without progress. Loading the project and
  # checking intervals is one uninterrupted step, so set this above the time
  # that takes for your project.
  liveness_timeout_seconds: 900
```

`pod_labels` cannot replace the labels dagctl sets on worker pods
(`app.kubernetes.io/name`, `app.kubernetes.io/managed-by`, `dagctl.io/*`).
A pod template key of the wrong type stops `dagctl run` with an error naming
the key.

## Cleanup (janitor)

`dagctl run` does not remove expired environments or old model versions, so a
slow cleanup can never hold up scheduling. Run the janitor separately, on a
schedule:

```bash
dagctl janitor --project-path .
```

It removes only what has passed its time-to-live (for SQLMesh: expired
environments and the physical tables no environment references any more). It
exits non-zero if the cleanup fails. On Kubernetes, run it as a daily CronJob
using the same image, service account and credentials as the worker pods.

## Deploying on Kubernetes

The [Helm chart](../charts/dagctl/README.md) installs the scheduler, the
janitor CronJob, service accounts, RBAC and the state volume for one project.

## Dispatch Modes

**`in-process`** (default) — tasks run sequentially in the `dagctl run` process.
Ideal for local development and small projects. No cluster required.

**`k8s`** — each batch of runnable tasks is submitted as a Kubernetes Job. The
runner polls Job status, reconciles in-flight Jobs on restart, recovers stale
tasks, and (optionally) uses leader election so multiple daemon replicas
coordinate. Requires `pip install 'dagctl[k8s]'` and `namespace`, `image`, and
`service_account` set in `dagctl.yaml` (or via flags).

### Applying changes

`dagctl run` only fills what the environment already defines. Changes to the
project reach an environment through a plan:

```bash
dagctl apply --environment prod
```

It compares the project with the environment and applies the difference
without prompting:

- New and changed models are created, filled, and then made live.
- **Models that are no longer in the project are removed from the
  environment.** A project with no models at all is refused, since that is
  nearly always a wrong path or an empty volume.
- If nothing differs it does nothing.

The project's unit tests run first (`--skip-tests` to skip them).

Only what the change adds or modifies is filled, together with what those
models read from. Other intervals that are merely due are left to the
scheduler. With `--skip-backfill` nothing is filled: new and changed models
are made live empty and the scheduler fills them with its own Jobs. Until
then, anything reading the environment sees the empty tables.

It is the non-interactive step for a deployment pipeline. Put the review or
approval you need in front of the pipeline that runs it.

It can run while the scheduler is running:

- While the change is being made live, the scheduler reports
  `waiting_for_environment` and plans nothing. If an apply is interrupted at
  that point the environment stays that way; applying again finishes it.
- Every task carries the version of the model it was planned for. A worker
  checks it before running and again before reporting: if the model has
  changed or gone, or a plan is changing the environment, the task is
  recorded as overtaken (`superseded`). That is not a failure: it is not
  retried within its run, nothing more is started from that run, and the
  scheduler plans again at once against the new environment. Work for
  models the change did not touch carries on.
- The scheduler and workers take the models to run, and their order, from the
  environment, not from the project files in their image. They do not read
  the project's model files at all. An image that is older or newer than the
  applied plan runs the applied plan.

One overlap remains. If a model that the change reads from has due intervals
of its own, the apply fills them (it needs them to fill the change) and the
scheduler may be filling them too. For the usual kinds of model that is
wasted work, not wrong data: both write the same result. For a model that
appends on every run it can mean duplicate rows. Use `--skip-backfill` when
nothing may ever be filled twice.

### Task granularity

A time-partitioned incremental model gets one task per due interval, so its
intervals can be filled in parallel and tracked separately. Every other kind
gets one task for each unbroken stretch of due intervals, and SQLMesh
decides how to process it:

- a full refresh, seed or unique-key model is processed once however many
  intervals are due;
- a model that reads its own earlier output is processed in order;
- a model with a `lookback` window re-reads that window together with its
  newest interval, which is the only time SQLMesh does so.

A task waits for every upstream task whose time range overlaps its own, and
for the first run of an upstream that has never been loaded.

A first interval that begins before the model's own `start` is joined to the
one after it; SQLMesh does not run it by itself.

### Environments and signals

What is due is worked out with SQLMesh's own computation.

- In environments other than prod, forward-only changes are previews with
  their own record of what has been filled.
- A model with signals is planned only for the intervals its signals report
  as ready, and those intervals are held back for everything downstream of
  it as well, so nothing runs before the data it reads has arrived. A signal
  that raises counts as "not ready" and is logged.
- Signals are evaluated by the scheduler on every check. Keep them quick: a
  slow one delays all planning.

### What SQLMesh features are not supported

- **Auto-restatement** (`auto_restatement_cron`). The scheduler does not
  plan restatements.
- **Standalone audits.** They are not models and are not run. Audits
  attached to a model run with it as usual.
- **`before_all` / `after_all` run with every task**, not once per run,
  because every task is its own SQLMesh run. Keep them cheap and safe to
  repeat. A project that has them also gives up the per-task saving
  described under "Size and resources": each task reads the whole
  environment, so that their macros see every model.

### Size and resources

What each process reads decides what it costs:

- **Scheduler and workers** open the project for its configuration only.
  They never read the model files; what to run comes from the environment
  in SQLMesh state.
- **A worker** reads from state only its task's model and the models
  upstream of it, not the whole environment (unless the project has
  `before_all` / `after_all` statements; see above).
- **The scheduler** reads every snapshot of the environment when it starts
  and after each applied plan, keeps them, and on each later check re-reads
  only which intervals are filled. (This is for prod; other environments are
  read in full on every check.)
- **`dagctl apply`** is the one step that reads and parses every model.

SQLMesh parses with one process per CPU core it can see, which inside a
container is every core of the node whatever the CPU limit, and each process
needs memory. dagctl's processes use one unless `MAX_FORK_WORKERS` is set.

As an indication, a synthetic project of 518 models (about 3 MB of SQL) on
Postgres, on a single-node kind cluster with eight concurrent workers:

| | Time | Memory |
|---|---|---|
| `dagctl apply`, creating everything | about 90 s | about 1.4 GiB |
| Scheduler, first check after it starts or a plan lands | 10 to 30 s | up to 1.5 GiB |
| Scheduler, later checks | under 1 s | |
| One worker Job, start to finish | about 5 s | under 200 MiB |
| Filling everything: 1,639 tasks in 391 Jobs | under 6 min | |

Your models' own queries come on top of this.

### Failing work

A task that fails is retried up to `execution.max_retries` times within the
run. If it still fails, the run ends as `failed`, with everything that reads
from it left pending.

The continuous daemon then leaves that work alone for
`execution.failure_backoff_seconds` (default 300) before planning it again,
and doubles the wait after each further failed run, up to
`execution.failure_backoff_max_seconds` (default 3600). Work that depends on
it waits too; everything else carries on. A `task.deferred` event says when
the next attempt is due. The wait does not apply to a changed model (a newly
applied plan is tried straight away) or to `dagctl run --once`. Set
`failure_backoff_seconds: 0` to plan failing work on every cycle.

### Before the first plan

If the target environment does not exist yet, the daemon reports
`waiting_for_environment` and checks again every poll interval; it does not
exit. `dagctl run --once` and `--dry-run` report it as an error.

### State and history

The scheduler's own bookkeeping lives in a SQLite file (`--state-db`, or
`DAGCTL_STATE_DB`). Task history older than `execution.history_retention_days`
(default 30) is deleted. `dagctl status` and `dagctl logs` read the same
file, and take its location and the project path from `DAGCTL_STATE_DB` and
`DAGCTL_PROJECT_PATH` when the flags are not given.

### Restarts and shutdown in `k8s` mode

- **SIGTERM** (a rollout, a config change, a node drain) stops the scheduler
  and leaves worker Jobs running. In the continuous daemon, **SIGINT**
  (Ctrl-C) stops it and deletes the Jobs it started; with `--once`, Ctrl-C
  leaves them running.
- On start, the scheduler lists its own Jobs (label `dagctl.io/scheduler`)
  and waits for any that are still running before it plans anything new, even
  if its state database has no record of them. This is what keeps a restart
  from running the same model interval twice at once; it also means new work
  waits behind those Jobs. If the Jobs cannot be listed, the scheduler exits
  and is restarted, and never plans on a failed lookup.
- Results of surviving Jobs are only recorded if the state database survived
  too. Keep `.dagctl/state.db` on persistent storage.
- Two schedulers in one namespace must have different identities. The
  identity defaults to a hash of the environment and project path; set
  `scheduler_id` in `dagctl.yaml` when those are the same for both.
- If Kubernetes refuses a Job outright (invalid spec, forbidden, missing
  namespace), the tasks in it fail with the API server's message, subject to
  the normal retry limit. Throttling, name conflicts and server errors are
  retried.

## Writing an Executor Plugin

An executor is any class implementing the `Executor` protocol:

```python
from dagctl.models import DAGInfo, IntervalTask, TaskResult

class MyExecutor:
    def check_intervals(self, project_path: str, environment: str) -> list[IntervalTask]: ...
    def execute(self, task: IntervalTask, project_path: str, environment: str) -> TaskResult: ...
    def get_dag(self, project_path: str, environment: str) -> DAGInfo: ...
```

Register it via an entry point so `dagctl run` can discover it:

```toml
# pyproject.toml
[project.entry-points."dagctl.executors"]
myengine = "my_package:MyExecutor"
```

With multiple executors installed, select one with `--executor myengine`.

## Cloud (hosted state)

The base install includes OAuth authentication and a hosted SQLMesh
**state** backend served through dagctl's pg-proxy. This is separate from the
executor's own SQLite bookkeeping — it configures where *SQLMesh* keeps its
state.

```bash
# Authenticate
dagctl cloud auth login --org acme
dagctl cloud auth status
dagctl cloud auth logout

# Set the active project
dagctl cloud use-project my-project
dagctl cloud use-project my-project -k     # skip SSL verification (dev)

# Generate / inspect SQLMesh config
dagctl cloud config generate               # config.yaml → config.py
dagctl cloud config current
```

In your SQLMesh `config.py`, wire the state connection through dagctl. It
auto-refreshes the JWT and resolves the org/project from `~/.dagctl/`:

```python
import os
from dagctl import get_state_connection
from sqlmesh.core.config import Config

gateways = {
    "snowflake": {
        "connection": {
            "type": "snowflake",
            "account": os.environ.get("SNOWFLAKE_ACCOUNT"),
            "user": os.environ.get("SNOWFLAKE_USER"),
            # ...
        },
        "state_connection": get_state_connection(),   # hosted state via pg-proxy
    },
}

config = Config(gateways=gateways, default_gateway="snowflake")
```

For a fully local setup with no cloud dependency, point `state_connection` at a
local backend instead (e.g. `{"type": "duckdb", "database": ".dagctl/sqlmesh_state.db"}`)
and skip the auth steps entirely.

### `get_state_connection()`

Returns a PostgreSQL connection dict for SQLMesh's hosted state, refreshing the
JWT when expired:

```python
{
    "type": "postgres",
    "host": "<your dagctl state endpoint>",
    "port": 5432,
    "database": "org_acme_myproject",
    "user": "acme/myproject",
    "password": "<jwt-token>",
    "sslmode": "require",
}
```

Parameters: `gateway` (optional, defaults to current project), `insecure`
(optional, skips SSL verification for dev).

### Configuration directory

```
~/.dagctl/
├── config.yaml   # current org/project context
└── auth.json     # OAuth tokens (0600 permissions)
```

## Troubleshooting

**"No dagctl executors installed."** — Install an executor plugin:
`pip install ./sqlmesh` from a checkout of this repository.

**"Multiple executors installed."** — Disambiguate with `--executor <name>`.

**"K8s dispatch requires namespace, image, service_account."** — Set them in
`dagctl.yaml` under `k8s:`, or pass `--k8s-namespace/--k8s-image/--k8s-service-account`.

**"No runs found. State database does not exist."** — Nothing has run yet for
this project, or you're pointing at the wrong `--state-db` / `--project-path`.

**"Not authenticated."** — Only relevant when your SQLMesh `config.py` uses
`get_state_connection()` for hosted state. Run `dagctl cloud auth login --org <org>`,
or switch to a local state backend.

## License

Apache-2.0

## Support

- Documentation: https://docs.dagctl.io
- Email: support@scalecraft.dev
