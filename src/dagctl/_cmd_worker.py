"""`dagctl worker` — K8s Job entrypoint that executes tasks from DAGCTL_TASKS."""

import click


@click.command(hidden=True)
@click.option(
    "--project-path",
    default=".",
    envvar="DAGCTL_PROJECT_PATH",
    help="Path to the SQLMesh project directory.",
)
@click.option(
    "--environment",
    required=True,
    envvar="DAGCTL_ENVIRONMENT",
    help="Target environment (e.g. prod, dev).",
)
@click.option(
    "--executor",
    "executor_name",
    default=None,
    envvar="DAGCTL_EXECUTOR",
    help="Executor plugin name. Auto-detected if not specified.",
)
def worker(project_path, environment, executor_name):
    """Execute tasks from DAGCTL_TASKS env var (K8s Job entrypoint).

    This is the entrypoint used inside K8s Job pods. You can also use it
    locally to debug task execution by setting DAGCTL_TASKS to a JSON array of
    tasks, e.g.:

      DAGCTL_TASKS='[{"task_id":"t1","model_fqn":"db.m","interval_start_ms":0,"interval_end_ms":1}]'
      dagctl worker --environment dev --project-path .
    """
    from .cloud.protection import set_target_environment
    from .executor import ExecutorError, resolve_executor
    from .worker import run_worker

    # Must happen before the project's config is loaded: a hosted config.py
    # checks environment protection when it asks for the state connection.
    set_target_environment(environment)

    try:
        executor_cls = resolve_executor(executor_name)
    except ExecutorError as e:
        raise click.UsageError(str(e))

    exit_code = run_worker(
        executor=executor_cls(),
        project_path=project_path,
        environment=environment,
    )
    raise SystemExit(exit_code)
