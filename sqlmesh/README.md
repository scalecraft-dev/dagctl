# dagctl-sqlmesh

SQLMesh executor plugin for [dagctl](../README.md).

It turns a SQLMesh project into the per-model, per-interval task graph that
dagctl schedules, including dependencies between models of different grains
(a daily model waits for all of its hourly upstream intervals), and runs each
task with `sqlmesh` bounded to that interval.

## Install

Not yet released to PyPI. From a checkout of this repository:

```bash
pip install -e . -e ./sqlmesh
```

The plugin registers itself under the `dagctl.executors` entry point, so
`dagctl run` finds it without extra configuration.

## Develop

From the repository root:

```bash
pip install -e '.[dev]' -e './sqlmesh[dev]'
pytest sqlmesh/tests/unit
```

The integration tests need a local kind cluster with Postgres:

```bash
cd sqlmesh/tests/integration
make test
```
