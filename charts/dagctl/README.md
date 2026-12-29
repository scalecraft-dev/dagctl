# dagctl Helm chart

Runs one project on Kubernetes with the dagctl executor:

- a **scheduler** Deployment (`dagctl run`) that works out which model
  intervals are missing and creates a Kubernetes Job for each batch,
- **worker** Jobs (`dagctl worker`) created by the scheduler in the same
  namespace,
- a **janitor** CronJob (`dagctl janitor`) that removes expired environments
  and unreferenced tables,
- the service accounts, the Role the scheduler needs to manage Jobs, and a
  volume for the scheduler's state file.

Optionally, an **apply** Job (`dagctl apply`) makes the environment match the
project in each new image; see "Applying changes" below.

## Install

Build an image that contains dagctl, the executor plugin, your warehouse's
SQLMesh extras and your project. The repository `Dockerfile` builds the base
(dagctl and the plugin); derive your project image from it:

```dockerfile
FROM dagctl-base:latest            # docker build -t dagctl-base . (repository root)
USER root
# The engine extras your project config needs, e.g. bigquery, snowflake, postgres
RUN pip install --no-cache-dir 'sqlmesh[postgres]'
COPY --chown=1000:1000 . /app/project
USER 1000
```

Then:

```bash
helm install demo ./charts/dagctl \
  --namespace data-pipelines --create-namespace \
  --set image.repository=registry.example/my-project \
  --set image.tag=2026-12-29 \
  --set project.environment=prod
```

`image.repository`, `image.tag` and `project.environment` are required.

## Applying changes

The scheduler only fills what the environment already defines. New, changed
and removed models reach the environment through a plan. Two ways:

- **In your own pipeline.** Run `dagctl apply --environment prod` (or
  `sqlmesh plan`) wherever you review and release changes. Leave
  `apply.enabled` off.
- **From the cluster, on deploy.** Set `apply.enabled: true`. A Job runs
  `dagctl apply` once for each new image (or other change to its settings)
  and does nothing when the environment already matches. Deploying an image
  then deploys its models, so the review belongs in front of whatever
  changes `image.tag`. The Job's name follows its content, which is what
  makes it run again for a new image and not on an unrelated upgrade.

Either way the scheduler keeps running: it takes the models and their order
from the environment, waits while a change is being made live, and plans
again once it is. The scheduler also waits, without failing, when no plan has
been applied yet.

By default the apply fills new and changed models itself before making them
live. With `apply.skipBackfill: true` it makes them live empty and the
scheduler fills them with its Jobs; readers see empty tables until then.

## Credentials

Every pod that loads the project needs to reach the warehouse and the
engine's state database: the scheduler, the workers and the janitor. Two ways:

- **Cloud identity.** Annotate the service accounts
  (`scheduler.serviceAccount.annotations`, `worker.serviceAccount.annotations`)
  for GKE Workload Identity or EKS IAM roles. The janitor uses the worker
  service account.
- **Secrets.** List them under `env` / `envFrom`; they are added to all three.

## Project code

By default the project is expected inside the image at `project.path`. The
chart mounts a scratch volume at `<project.path>/.cache`, where the engine
writes its cache, so the project files themselves can stay read-only
(`project.cacheVolume.enabled`).

To deliver the project another way (for example a git-sync init container),
set `volumes`, `volumeMounts` and `initContainers`; they are applied to all
three pod types. Pin the init container to a commit, not a branch: each worker
Job fetches the code when it starts, while the scheduler keeps what it loaded
at startup, so a moving branch means they can disagree.

## State

The scheduler keeps its bookkeeping in a SQLite file on a persistent volume
(`persistence.*`). The chart always runs a single scheduler and replaces it
(rather than rolling) on upgrade, because the file has one writer. Worker
Jobs that are running during an upgrade keep running; the new scheduler waits
for them to finish before it plans new work. With `persistence.enabled=false`
it still waits, but cannot record how those Jobs ended.

This is separate from the engine's own state (for SQLMesh, the state
connection in your project config), which you provide.

## Security

The scheduler may create Jobs in its namespace under any service account
there, which in practice gives it the reach of every service account in that
namespace. Install each release into a namespace of its own. Worker and
janitor pods get no Kubernetes API access.

Literal `env` values are stored in a ConfigMap and in each Job. Use
`valueFrom.secretKeyRef` or `envFrom` for anything secret.

## Testing

`tests/e2e/test_chart.py` installs this chart into a disposable kind cluster
and runs a real SQLMesh project through it (Postgres as warehouse and state),
including a scheduler restart mid-run and a failing model:

```bash
make e2e          # create the cluster, build images, run the test
make e2e-down     # delete the cluster
```

The cluster uses its own kubeconfig file under `.e2e/`; your own kubeconfig
is never read or changed.

## Values

See [`values.yaml`](values.yaml); every value is documented there.
