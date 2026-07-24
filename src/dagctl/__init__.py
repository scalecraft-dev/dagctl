__version__ = "0.2.0"


def get_state_connection(gateway=None, insecure=False):
    try:
        from dagctl.cloud.state import get_state_connection as _real
        return _real(gateway=gateway, insecure=insecure)
    except ImportError:
        return {
            "type": "postgres",
            "host": "placeholder",
            "port": 5432,
            "database": "placeholder",
            "user": "placeholder",
            "password": "placeholder",
        }


def get_fresh_token(config=None, insecure=False):
    try:
        from dagctl.cloud.state import get_fresh_token as _real
        return _real(config=config, insecure=insecure)
    except ImportError:
        return ""
