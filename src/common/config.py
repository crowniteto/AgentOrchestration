"""Configuration with scoped environment variable import and root validation.

Fixes:
- Issue #611: Avoid importing unrelated AO_ variables — environment scope
- Issue #2313: Validate config root is an object — file loading
"""

import os
import json
from typing import Any, Dict, FrozenSet, Optional


class ConfigurationError(Exception):
    """Raised when configuration is invalid."""
    pass


class Config:
    # Allowlist of documented config override keys (without AO_ prefix).
    # Only these environment variables will be imported from AO_ overrides.
    ALLOWED_CONFIG_KEYS: FrozenSet[str] = frozenset({
        "APP.NAME",
        "APP.PORT",
        "APP.HOST",
        "APP.DEBUG",
        "DATABASE.HOST",
        "DATABASE.PORT",
        "DATABASE.NAME",
        "DATABASE.USER",
        "REDIS.HOST",
        "REDIS.PORT",
        "LOG.LEVEL",
        "LOG.FORMAT",
        "SCHEDULER.MAX_WORKERS",
        "SCHEDULER.QUEUE_SIZE",
        "API.RATE_LIMIT",
        "API.TIMEOUT",
    })

    def __init__(self, config_path: Optional[str] = None):
        self._data: Dict[str, Any] = {}
        if config_path:
            self.load(config_path)
        self._load_env_overrides()

    def load(self, path: str) -> None:
        """Load configuration from a JSON file.

        The file must contain a JSON object at the root level.
        Arrays, strings, numbers, booleans, and null are rejected.

        Args:
            path: Path to the JSON configuration file.

        Raises:
            ConfigurationError: If the file's root JSON value is not an object (dict).
            FileNotFoundError: If the file does not exist.
            json.JSONDecodeError: If the file is not valid JSON.
        """
        with open(path) as f:
            data = json.load(f)

        if not isinstance(data, dict):
            raise ConfigurationError(
                f"Configuration root must be a JSON object, got {type(data).__name__}. "
                f"Ensure the config file contains a top-level {{...}} object, "
                f"not a {type(data).__name__}."
            )

        self._data = data

    def _load_env_overrides(self) -> None:
        """Import only AO_ environment variables that match the allowlist.

        Previously, any AO_ prefixed variable was imported into the config
        tree, which caused runtime-only values (like AO_AGENT_ID) to leak
        into config snapshots. Now only documented keys are accepted.
        """
        prefix = "AO_"
        for key, value in os.environ.items():
            if key.startswith(prefix):
                config_key = key[len(prefix):].lower().replace("_", ".")
                if config_key.upper() in self.ALLOWED_CONFIG_KEYS:
                    self._set_nested(config_key, value)
                # Silently skip undocumented AO_ variables

    def _set_nested(self, key: str, value: Any) -> None:
        parts = key.split(".")
        current = self._data
        for part in parts[:-1]:
            if part not in current:
                current[part] = {}
            current = current[part]
        current[parts[-1]] = value

    def get(self, key: str, default: Any = None) -> Any:
        parts = key.split(".")
        current = self._data
        for part in parts:
            if isinstance(current, dict):
                current = current.get(part)
                if current is None:
                    return default
            else:
                return default
        return current

    def set(self, key: str, value: Any) -> None:
        self._set_nested(key, value)

    def to_dict(self) -> Dict:
        return self._data
