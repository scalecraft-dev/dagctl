"""dagctl - pipeline executor and command-line client for the dagctl platform."""

__version__ = "0.5.0.dev0"

# SQLMesh integration for hosted state (used from a project's config.py)
from .cloud.protection import check_environment_protection
from .cloud.state import get_fresh_token, get_state_connection

__all__ = ["get_state_connection", "get_fresh_token", "check_environment_protection", "__version__"]
