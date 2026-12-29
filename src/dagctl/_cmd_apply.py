"""`dagctl apply` — apply the project's pending changes to an environment."""

import click


@click.command()
@click.option(
    "--project-path",
    default=".",
    envvar="DAGCTL_PROJECT_PATH",
    type=click.Path(exists=True),
    help="Path to the project directory.",
)
@click.option(
    "--environment",
    required=True,
    envvar="DAGCTL_ENVIRONMENT",
    help="Environment to apply to (e.g. prod).",
)
@click.option(
    "--executor",
    "executor_name",
    default=None,
    envvar="DAGCTL_EXECUTOR",
    help="Executor plugin name. Auto-detected if not specified.",
)
@click.option(
    "--skip-backfill",
    is_flag=True,
    help=(
        "Do not fill new or changed models as part of the apply; leave that to "
        "the scheduler. The environment points at the new, still empty, tables "
        "until it has."
    ),
)
@click.option("--skip-tests", is_flag=True, help="Do not run the project's unit tests first.")
def apply(project_path, environment, executor_name, skip_backfill, skip_tests):
    """Apply the project's pending changes to an environment.

    Compares the project with the environment and, if they differ, applies the
    difference without prompting: new and changed models are created, filled
    (unless --skip-backfill) and then made live. Does nothing when there is
    no difference; intervals that are merely due are the scheduler's job.

    This is the non-interactive step for a deployment pipeline: put whatever
    review or approval you need in front of the pipeline that runs it. It is
    safe to run while `dagctl run` is scheduling the same environment; work
    in flight when the change goes live is planned again against the result.
    """
    from .cloud.protection import set_target_environment
    from .executor import ExecutorError, SupportsApply, resolve_executor

    # Must happen before the project's config is loaded: a hosted config.py
    # checks environment protection when it asks for the state connection.
    set_target_environment(environment)

    try:
        executor_cls = resolve_executor(executor_name)
    except ExecutorError as e:
        raise click.UsageError(str(e))

    executor = executor_cls()
    if not isinstance(executor, SupportsApply):
        raise click.ClickException(
            f"The '{executor_cls.__name__}' executor does not support applying changes."
        )

    try:
        summary = executor.apply(
            project_path, environment, skip_backfill=skip_backfill, skip_tests=skip_tests
        )
    except Exception as e:
        raise click.ClickException(f"Apply to '{environment}' failed: {e}")
    finally:
        close = getattr(executor, "close", None)
        if close:
            close()
    click.echo(summary)
