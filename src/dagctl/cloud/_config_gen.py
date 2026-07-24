"""Pure config-text generation for the cloud project commands.

Deterministic string builders with no Click/console/HTTP dependency — detection
of local config, and generation of YAML / Python / env-var SQLMesh state config.
Kept separate from projects.py so the command layer stays thin and these stay
independently testable.
"""

from pathlib import Path
from typing import Any


def detect_gateways_from_config() -> list[str]:
    """Detect gateway names from local config.yaml."""
    import yaml

    config_paths = [
        Path("config.yaml"),
        Path("config.yml"),
    ]

    for config_path in config_paths:
        if config_path.exists():
            try:
                with open(config_path) as f:
                    config_data = yaml.safe_load(f)
                if config_data and "gateways" in config_data:
                    return list(config_data["gateways"].keys())
            except Exception:
                pass

    return []


def detect_config_format() -> str | None:
    """Detect config format based on existing files.

    Returns 'yaml', 'python', or None if not detected.
    """
    if Path("config.py").exists():
        return "python"
    elif Path("config.yaml").exists() or Path("config.yml").exists():
        return "yaml"
    return None


def generate_yaml_config(
    gateways: list[str],
    credentials: dict[str, Any],
    org_name: str,
    project_name: str,
) -> str:
    """Generate YAML config snippet for SQLMesh state connection."""
    lines = [
        f"# dagctl state config for project: {project_name}",
        f"# Organization: {org_name}",
        f"# Expires: {credentials.get('expires_at', 'unknown')}",
        f"# Refresh with: dagctl use-project {project_name} -k",
        "",
        "gateways:",
    ]

    for gateway in gateways:
        lines.extend([
            f"  {gateway}:",
            "    state_connection:",
            "      type: postgres",
            f"      host: {credentials['host']}",
            f"      port: {credentials['port']}",
            f"      database: {credentials['database']}",
            f"      user: {credentials['user']}",
            f"      password: {credentials['password']}",
        ])

    return "\n".join(lines)


def generate_python_config(
    gateways: list[str],
    credentials: dict[str, Any],
    org_name: str,
    project_name: str,
) -> str:
    """Generate Python config snippet for SQLMesh state connection."""
    lines = [
        f"# dagctl state config for project: {project_name}",
        f"# Organization: {org_name}",
        "# Expires: Token auto-refreshes via dagctl",
        f"# Set project: dagctl use-project {project_name} -k",
        "",
        "# Import dagctl state connection helper",
        "from dagctl import get_state_connection",
        "",
        "# Example: Add state_connection to your gateway(s)",
        "gateways = {",
    ]

    for gateway in gateways:
        lines.append(f'    "{gateway}": {{')
        lines.append('        "state_connection": get_state_connection(),')
        lines.append('    },')

    lines.append("}")
    lines.append("")
    lines.append("# Note: get_state_connection() will automatically refresh the JWT token")
    lines.append("# when it expires, so you don't need to manually refresh credentials.")

    return "\n".join(lines)


def generate_env_content(
    gateways: list[str],
    credentials: dict[str, Any],
    org_name: str,
    project_name: str,
    export_format: bool = False,
) -> str:
    """Generate environment variables for SQLMesh state connection.

    Args:
        gateways: List of gateway names
        credentials: Credentials dict with host, port, database, user, password
        org_name: Organization name for comments
        project_name: Project name for comments
        export_format: If True, output shell export commands (for eval)
    """
    lines = []

    if not export_format:
        lines.extend([
            f"# dagctl state credentials for project: {project_name}",
            f"# Organization: {org_name}",
            f"# Expires: {credentials.get('expires_at', 'unknown')}",
            "# Refresh with: dagctl config generate",
            "",
        ])

    prefix_fmt = "export " if export_format else ""

    for gateway in gateways:
        gateway_upper = gateway.upper()
        prefix = f"SQLMESH__GATEWAYS__{gateway_upper}__STATE_CONNECTION"

        lines.extend([
            f"{prefix_fmt}{prefix}__TYPE=postgres",
            f"{prefix_fmt}{prefix}__HOST={credentials['host']}",
            f"{prefix_fmt}{prefix}__PORT={credentials['port']}",
            f"{prefix_fmt}{prefix}__DATABASE={credentials['database']}",
            f"{prefix_fmt}{prefix}__USER={credentials['user']}",
            f"{prefix_fmt}{prefix}__PASSWORD={credentials['password']}",
        ])
        if not export_format:
            lines.append("")

    return "\n".join(lines)


def convert_yaml_to_python_config(
    yaml_config: dict[str, Any], org_name: str, project_name: str
) -> str:
    """Convert YAML config to Python config with auto-refreshing state connection.

    Args:
        yaml_config: Parsed YAML config dictionary
        org_name: Organization name
        project_name: Project name

    Returns:
        Python config file content as string
    """
    lines = [
        f'"""SQLMesh configuration for {project_name}',
        "",
        "Auto-generated from config.yaml by dagctl.",
        "State connection uses dagctl's auto-refreshing credentials.",
        '"""',
        "",
        "import datetime",
        "import os",
        "from dagctl import get_state_connection",
        "from sqlmesh.core.config import Config",
        "",
    ]

    # Build config dict
    config_dict = {}

    # Process gateways
    if "gateways" in yaml_config:
        gateways_dict = {}
        for gateway_name, gateway_config in yaml_config["gateways"].items():
            gateways_dict[gateway_name] = {}

            # Add connection config
            if "connection" in gateway_config:
                conn = {}
                for key, value in gateway_config["connection"].items():
                    if isinstance(value, str) and value.startswith("{{") and value.endswith("}}"):
                        # Store as placeholder for os.environ - will be formatted later
                        env_var = (
                            value.strip("{{ }}")
                            .replace("env_var('", "")
                            .replace("')", "")
                            .replace('")', "")
                        )
                        conn[key] = f"__ENV__{env_var}__"
                    else:
                        conn[key] = value
                gateways_dict[gateway_name]["connection"] = conn

            # Note: state_connection will be added dynamically

        config_dict["gateways"] = gateways_dict

    # Add default_gateway
    if "default_gateway" in yaml_config:
        config_dict["default_gateway"] = yaml_config["default_gateway"]

    # Add model_defaults
    if "model_defaults" in yaml_config:
        config_dict["model_defaults"] = yaml_config["model_defaults"]

    # Now generate the Python code
    lines.append("# Build gateways with auto-refreshing state connection")
    lines.append("gateways = {")

    if "gateways" in config_dict:
        for gateway_name, gateway_config in config_dict["gateways"].items():
            lines.append(f'    "{gateway_name}": {{')

            # Add connection config
            if "connection" in gateway_config:
                lines.append('        "connection": {')
                for key, value in gateway_config["connection"].items():
                    if (
                        isinstance(value, str)
                        and value.startswith("__ENV__")
                        and value.endswith("__")
                    ):
                        env_var = value.replace("__ENV__", "").replace("__", "")
                        lines.append(f'            "{key}": os.environ.get("{env_var}"),')
                    elif isinstance(value, str):
                        lines.append(f'            "{key}": "{value}",')
                    elif isinstance(value, (int, float, bool)):
                        lines.append(f'            "{key}": {value},')
                    else:
                        lines.append(f'            "{key}": {repr(value)},')
                lines.append('        },')

            # Add auto-refreshing state connection
            lines.append('        "state_connection": get_state_connection(),')

            lines.append('    },')

    lines.append("}")
    lines.append("")

    # Create Config object
    lines.append("# Create SQLMesh Config object")
    lines.append("config = Config(")
    lines.append("    gateways=gateways,")

    if "default_gateway" in config_dict:
        lines.append(f'    default_gateway="{config_dict["default_gateway"]}",')

    if "model_defaults" in config_dict:
        lines.append("    model_defaults={")
        for key, value in config_dict["model_defaults"].items():
            if isinstance(value, str):
                lines.append(f'        "{key}": "{value}",')
            else:
                lines.append(f'        "{key}": {repr(value)},')
        lines.append("    },")

    lines.append(")")
    lines.append("")

    return "\n".join(lines)
