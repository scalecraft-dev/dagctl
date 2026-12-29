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

It does not plan or apply changes to an environment. Apply plans with your
existing process (for SQLMesh, `sqlmesh plan`), then roll out the matching
image.

## Install

Build an image that contains dagctl, the executor plugin and your project
(see the repository `Dockerfile`), then:

```bash
helm install ape ./charts/dagctl \
  --namespace data-pipelines --create-namespace \
  --set image.repository=registry.example/my-project \
  --set image.tag=2026-12-29 \
  --set project.environment=prod
```

`image.repository`, `image.tag` and `project.environment` are required.

## Credentials

Every pod that loads the project needs to reach the warehouse and the
engine's state database: the scheduler, the workers and the janitor. Two ways:

- **Cloud identity.** Annotate the service accounts
  (`scheduler.serviceAccount.annotations`, `worker.serviceAccount.annotations`)
  for GKE Workload Identity or EKS IAM roles. The janitor uses the worker
  service account.
- **Secrets.** List them under `env` / `envFrom`; they are added to all three.

## Project code

By default the project is expected inside the image at `project.path`. To
deliver it another way (for example a git-sync init container), set
`volumes`, `volumeMounts` and `initContainers`; they are applied to all three
pod types so each sees the same code.

## State

The scheduler keeps its bookkeeping in a SQLite file on a persistent volume
(`persistence.*`). The chart always runs a single scheduler and replaces it
(rather than rolling) on upgrade, because the file has one writer. Worker
Jobs that are running during an upgrade keep running and are picked up by the
new scheduler.

This is separate from the engine's own state (for SQLMesh, the state
connection in your project config), which you provide.

## Values

See [`values.yaml`](values.yaml); every value is documented there.
