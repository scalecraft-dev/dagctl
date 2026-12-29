import click

from . import __version__
from ._cmd_apply import apply
from ._cmd_janitor import janitor
from ._cmd_logs import logs
from ._cmd_run import run
from ._cmd_status import status
from ._cmd_worker import worker
from .cloud.auth import auth
from .cloud.projects import config_current, config_generate, use_project


@click.group(invoke_without_command=True)
@click.version_option(version=__version__)
@click.pass_context
def cli(ctx):
    """dagctl - Pipeline operations platform."""
    # Show help and exit 0 when called bare; Click's own default for this
    # changed to exit code 2 in 8.2.
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


cli.add_command(run)
cli.add_command(worker)
cli.add_command(status)
cli.add_command(logs)
cli.add_command(janitor)
cli.add_command(apply)


# ---------------------------------------------------------------------------
# Hosted-platform commands
# ---------------------------------------------------------------------------


def _register_hosted(group):
    """Attach the hosted-platform commands (`auth`, `use-project`, `config`).

    They are registered at the top level, where released versions document
    them, and again under `cloud` as an alias.
    """

    @click.group()
    def config():
        """View and manage hosted-platform configuration."""

    config.add_command(config_generate, name="generate")
    config.add_command(config_current, name="current")

    @group.group()
    def cloud():
        """Hosted-platform commands (alias for the top-level commands)."""

    for target in (group, cloud):
        target.add_command(auth)
        target.add_command(use_project)
        target.add_command(config)


_register_hosted(cli)


def main():
    cli()


if __name__ == "__main__":
    main()
