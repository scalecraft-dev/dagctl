import click

from . import __version__
from ._cmd_logs import logs
from ._cmd_run import run
from ._cmd_status import status
from ._cmd_worker import worker


@click.group()
@click.version_option(version=__version__)
def cli():
    """dagctl - Pipeline operations platform."""
    pass


cli.add_command(run)
cli.add_command(worker)
cli.add_command(status)
cli.add_command(logs)


# ---------------------------------------------------------------------------
# Cloud commands (optional dependency)
# ---------------------------------------------------------------------------


def _register_cloud(group):
    """Attach the `cloud` command group, gated on the optional cloud extra.

    When the cloud extra is not installed, a stub group is registered that
    explains how to install it.
    """
    try:
        from .cloud.auth import auth
        from .cloud.projects import config_current, config_generate, use_project
    except ImportError:

        @group.group(invoke_without_command=True)
        def cloud():
            """Cloud features (not installed). Install with: pip install 'dagctl[cloud]'"""
            raise click.UsageError(
                "Cloud features are not installed.\n\n  pip install 'dagctl[cloud]'"
            )

        return

    @group.group()
    def cloud():
        """Cloud authentication and project management."""

    cloud.add_command(auth)
    cloud.add_command(use_project)

    @cloud.group()
    def config():
        """View and manage cloud configuration."""

    config.add_command(config_generate, name="generate")
    config.add_command(config_current, name="current")


_register_cloud(cli)


def main():
    cli()


if __name__ == "__main__":
    main()
