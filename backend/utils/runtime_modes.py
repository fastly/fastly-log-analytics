from __future__ import annotations

import os

_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_KNOWN_DEV_SECRETS = {
    "HIGH_SCALE_CURSOR_SECRET": "fla_local_dev_cursor_secret",
    "CURSOR_SECRET": "fla_local_dev_cursor_secret",
    "SESSION_TOKEN_SECRET": "fla_local_dev_session_secret",
    "CLICKHOUSE_PASSWORD": "fla_local_dev",
}


def _env_flag_enabled(variable: str) -> bool:
    return os.environ.get(variable, "").strip().lower() in _TRUTHY_ENV_VALUES


def mock_mode_enabled(variable: str) -> bool:
    enabled = _env_flag_enabled(variable)
    if enabled and _env_flag_enabled("FLA_PRODUCTION"):
        raise RuntimeError(f"{variable} must not be enabled in production")
    return enabled


def validate_mock_modes() -> None:
    for variable in ("FASTLY_MOCK_MODE", "FASTLY_API_MOCK", "OAUTH_MOCK_IDP"):
        mock_mode_enabled(variable)
    if _env_flag_enabled("FLA_PRODUCTION"):
        for variable, dev_value in _KNOWN_DEV_SECRETS.items():
            if os.environ.get(variable, "").strip() == dev_value:
                raise RuntimeError(
                    f"{variable} is set to the public local-development default; "
                    "set a unique random secret before running with FLA_PRODUCTION enabled"
                )
