"""`dagctl run` — run missing pipeline intervals."""

import sys
from pathlib import Path

import click

from ._click_ext import RequiredEnvironment


@click.command()
@click.option(
    "--project-path",
    default=".",
    envvar="DAGCTL_PROJECT_PATH",
    type=click.Path(exists=True),
    help="Path to the SQLMesh project directory.",
)
@click.option(
    "--environment",
    cls=RequiredEnvironment,
    default=None,
    help="Target environment (e.g. prod, dev).",
)
@click.option("--once", is_flag=True, help="Run a single cycle then exit.")
@click.option("--dry-run", is_flag=True, help="Show what would run without executing.")
@click.option(
    "--executor",
    default=None,
    help="Executor plugin name. Auto-detected if not specified.",
)
@click.option(
    "--poll-interval",
    default=None,
    type=int,
    help="Seconds between check_intervals cycles (continuous mode).",
)
@click.option(
    "--state-db",
    default=None,
    envvar="DAGCTL_STATE_DB",
    type=click.Path(),
    help="Path to SQLite state database. Default: {project-path}/.dagctl/state.db",
)
@click.option(
    "--output",
    type=click.Choice(["console", "json"]),
    default=None,
    help="Output format. Default: console for TTY, json for pipes.",
)
@click.option(
    "--dispatch",
    type=click.Choice(["in-process", "k8s"]),
    default=None,
    help="Dispatch mode: in-process (default) or k8s.",
)
@click.option("--k8s-namespace", default=None, help="K8s namespace for worker Jobs.")
@click.option("--k8s-image", default=None, help="Container image for worker pods.")
@click.option("--k8s-service-account", default=None, help="K8s ServiceAccount for worker pods.")
@click.option(
    "--max-concurrent-jobs",
    default=None,
    type=int,
    help="Max K8s Jobs in-flight simultaneously.",
)
@click.option(
    "--leader-election",
    is_flag=True,
    default=None,
    help="Enable K8s Lease-based leader election (for multi-replica daemon).",
)
@click.option(
    "--health-port",
    default=None,
    type=int,
    help="Port for /healthz and /readyz endpoints (default: 8080).",
)
def run(
    project_path,
    environment,
    once,
    dry_run,
    executor,
    poll_interval,
    state_db,
    output,
    dispatch,
    k8s_namespace,
    k8s_image,
    k8s_service_account,
    max_concurrent_jobs,
    leader_election,
    health_port,
):
    """Run missing pipeline intervals."""
    from .cloud.protection import set_target_environment

    # Must happen before the project's config is loaded: a hosted config.py
    # checks environment protection when it asks for the state connection.
    set_target_environment(environment)

    from ._event_handlers import ConsoleEventHandler, JSONEventHandler
    from ._render import render_dry_run
    from .config import ConfigError, build_config
    from .executor import EnvironmentNotFoundError, ExecutorError, resolve_executor
    from .runtime import build_dispatcher, run_pipeline

    db_path = Path(state_db) if state_db else Path(project_path) / ".dagctl" / "state.db"

    if output == "json":
        event_handler = JSONEventHandler()
    elif output == "console":
        event_handler = ConsoleEventHandler()
    else:
        event_handler = ConsoleEventHandler() if sys.stdout.isatty() else JSONEventHandler()

    try:
        executor_cls = resolve_executor(executor)
        config = build_config(
            project_path=project_path,
            environment=environment,
            db_path=db_path,
            event_handler=event_handler,
            cli_flags={
                "dispatch_mode": dispatch,
                "k8s_namespace": k8s_namespace,
                "k8s_image": k8s_image,
                "k8s_service_account": k8s_service_account,
                "max_concurrent_jobs": max_concurrent_jobs,
                "poll_interval_seconds": poll_interval,
                "leader_election_enabled": leader_election,
                "health_port": health_port,
            },
        )
    except (ExecutorError, ConfigError) as e:
        raise click.UsageError(str(e))

    no_environment_hint = (
        "\n\nApply a plan to create it, then run this again."
    )

    if dry_run:
        try:
            render_dry_run(executor_cls().check_intervals(project_path, environment))
        except EnvironmentNotFoundError as e:
            raise click.ClickException(str(e) + no_environment_hint)
        return

    try:
        dispatcher = build_dispatcher(config)
    except ConfigError as e:
        raise click.UsageError(str(e))
    if dispatcher is not None:
        click.echo(f"Dispatching to K8s namespace '{config.k8s_namespace}'")

    try:
        result = run_pipeline(config, executor_cls, dispatcher, once=once)
    except EnvironmentNotFoundError as e:
        # Only a one-off run gets here; the daemon waits for the environment.
        raise click.ClickException(str(e) + no_environment_hint)
    if once and result is not None and result.status == "idle":
        click.echo("No missing intervals found.")
