"""Custom Click parameter types for the dagctl CLI."""

import click


class RequiredEnvironment(click.Option):
    """An option that emits a helpful error when --environment is omitted."""

    def handle_parse_result(self, ctx, opts, args):
        if "environment" not in opts and not ctx.resilient_parsing:
            raise click.UsageError(
                "--environment is required. Specify which environment to run against.\n\n"
                "  dagctl run --environment prod\n"
                "  dagctl run --environment dev"
            )
        return super().handle_parse_result(ctx, opts, args)
