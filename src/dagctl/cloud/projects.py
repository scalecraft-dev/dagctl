"""Project commands for dagctl."""

import os
import sys
from pathlib import Path
from typing import Any

import click
import requests
import yaml
from rich.console import Console

from ._config_gen import (
    convert_yaml_to_python_config,
    detect_config_format,
    detect_gateways_from_config,
    generate_env_content,
    generate_python_config,
    generate_yaml_config,
)
from .config import DagctlConfig

console = Console()

# Re-exported for callers/tests that import the generators from this module.
__all__ = [
    "config_current",
    "config_generate",
    "convert_yaml_to_python_config",
    "detect_config_format",
    "detect_gateways_from_config",
    "generate_env_content",
    "generate_python_config",
    "generate_yaml_config",
    "use_project",
    "verify_project_exists",
]


def verify_project_exists(
    config: DagctlConfig, project: str, verify_ssl: bool = True
) -> dict[str, Any]:
    """Verify that a project exists in the organization.

    Returns:
        Project data dictionary
    """
    api_url = config.get_api_url()
    org_id = config.get_current_org()
    access_token = config.get_access_token()

    if not access_token:
        raise click.ClickException("Not authenticated. Run: dagctl auth login --org <org>")

    if not org_id:
        raise click.ClickException("No organization set. Run: dagctl auth login --org <org>")

    headers = {
        "Authorization": f"Bearer {access_token}",
        "X-Organization-ID": org_id,
    }

    # Look up the project to verify it exists
    projects_response = requests.get(
        f"{api_url}/api/v1/projects",
        headers=headers,
        verify=verify_ssl,
    )

    if projects_response.status_code == 401:
        raise click.ClickException(f"Authentication error (401): {projects_response.text}")

    if projects_response.status_code != 200:
        raise click.ClickException(
            f"Failed to list projects (HTTP {projects_response.status_code}): "
            f"{projects_response.text}"
        )

    projects = projects_response.json()

    project_data = None

    # Check if response is a list
    if isinstance(projects, list):
        for p in projects:
            if isinstance(p, dict):
                if p.get("name") == project or p.get("id") == project:
                    project_data = p
                    break
            elif isinstance(p, str):
                # If it's just project names/IDs as strings
                if p == project:
                    # Need to get full project details
                    project_data = {"name": p, "id": p}
                    break
    elif isinstance(projects, dict) and "projects" in projects:
        # Handle paginated response
        for p in projects["projects"]:
            if p.get("name") == project or p.get("id") == project:
                project_data = p
                break

    if not project_data:
        raise click.ClickException(f"Project '{project}' not found in organization")

    return project_data


@click.command("use-project")
@click.argument("project")
@click.option("--insecure", "-k", is_flag=True, help="Skip SSL certificate verification")
def use_project(project: str, insecure: bool) -> None:
    """Set the current project context.

    This command verifies the project exists and saves it as your current context.
    Use 'dagctl config generate' to create the SQLMesh config.

    Examples:

      # Set project context
      dagctl use-project my-project -k

      # Then generate config
      dagctl config generate
    """
    config = DagctlConfig()

    # Check authentication
    if not config.is_authenticated():
        console.print("[red]Not authenticated.[/red]")
        console.print("Run: [cyan]dagctl auth login --org <org>[/cyan]")
        sys.exit(1)

    verify_ssl = not insecure

    if insecure:
        import urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    console.print()
    console.print(f"[bold]Setting project context: {project}[/bold]")
    console.print()
    console.print("  Verifying project exists...", end="")

    try:
        project_data = verify_project_exists(config, project, verify_ssl)
        console.print(" [green]✓[/green]")
    except click.ClickException as e:
        console.print(" [red]✗[/red]")
        console.print(f"[red]{e.message}[/red]")
        sys.exit(1)

    # Save project context
    config.set_current_project(project)
    if "id" in project_data:
        config.set_current_project_id(project_data["id"])

    console.print()
    console.print(f"[green]✓ Project set: [bold]{project}[/bold][/green]")
    console.print()
    console.print("Next step:")
    console.print("  [cyan]dagctl config generate[/cyan]")
    console.print()


@click.command("generate")
@click.option("--output", "-o", default="config.py", help="Output file (default: config.py)")
def config_generate(output: str) -> None:
    """Translate config.yaml to config.py with auto-refreshing state connection.

    Reads your existing config.yaml and converts it to a Python config.py
    that uses dagctl's get_state_connection() for auto-refreshing credentials.

    Examples:

      # Generate config.py
      dagctl config generate

      # Custom output file
      dagctl config generate --output my_config.py
    """
    config = DagctlConfig()

    # Check authentication
    if not config.is_authenticated():
        console.print("[red]Not authenticated.[/red]")
        console.print("Run: [cyan]dagctl auth login --org <org>[/cyan]")
        sys.exit(1)

    # Check project context
    project = config.get_current_project()
    if not project:
        console.print("[red]No project set.[/red]")
        console.print("Run: [cyan]dagctl use-project <project> -k[/cyan]")
        sys.exit(1)

    # Find config.yaml
    config_yaml_path = None
    for path in [Path("config.yaml"), Path("config.yml")]:
        if path.exists():
            config_yaml_path = path
            break

    if not config_yaml_path:
        console.print("[red]No config.yaml found in current directory.[/red]")
        sys.exit(1)

    # Read and parse config.yaml
    console.print()
    console.print(f"[bold]Translating {config_yaml_path} to Python[/bold]")
    console.print()

    try:
        with open(config_yaml_path) as f:
            yaml_config = yaml.safe_load(f)
    except Exception as e:
        console.print(f"[red]Failed to parse {config_yaml_path}: {e}[/red]")
        sys.exit(1)

    # Convert to Python config
    org_name = config.get_current_org_name() or config.get_current_org()
    content = convert_yaml_to_python_config(yaml_config, org_name, project)

    # Write to file
    output_path = Path(output)
    with open(output_path, "w") as f:
        f.write(content)
    os.chmod(output_path, 0o600)

    console.print("  Converted config [green]✓[/green]")

    # Backup original config.yaml to avoid conflict
    backup_path = config_yaml_path.with_suffix(config_yaml_path.suffix + ".bak")
    config_yaml_path.rename(backup_path)
    console.print(f"  Backed up {config_yaml_path.name} → {backup_path.name} [green]✓[/green]")

    console.print()
    console.print(f"[green]✓ Generated: {output}[/green]")
    console.print(f"[green]✓ Original backed up: {backup_path.name}[/green]")
    console.print()
    console.print("Use this config with SQLMesh:")
    console.print("  [cyan]sqlmesh plan[/cyan]")
    console.print()


@click.command("current")
def config_current() -> None:
    """Show current organization and project context."""
    config = DagctlConfig()

    context = config.get_context_summary()

    console.print()
    console.print("[bold]Current Context[/bold]")
    console.print()

    if not context["authenticated"]:
        console.print("  [red]Not authenticated[/red]")
        console.print()
        console.print("  Run: [cyan]dagctl auth login --org <org>[/cyan]")
        return

    console.print(f"  Organization: [bold]{context['organization'] or 'not set'}[/bold]")
    console.print(f"  Project: [bold]{context['project'] or 'not set'}[/bold]")

    if context["credentials_expire"]:
        console.print(f"  Credentials expire: {context['credentials_expire']}")

    console.print(f"  API URL: {context['api_url']}")
    console.print(f"  PG Proxy: {config.get_pg_proxy_host()}:{config.get_pg_proxy_port()}")
    console.print()
