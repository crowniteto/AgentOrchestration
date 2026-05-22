"""Configuration management module."""

import json
import os
from typing import Any, Dict, Optional


class ConfigParseError(Exception):
    """Raised when a config file cannot be parsed, with path context."""
    def __init__(self, path: str, message: str):
        self.path = path
        super().__init__(f"Config parse error in {path}: {message}")


class Config:
    # Issue #2588: Allow literal underscores in override keys by supporting
    # a double-underscore escape: AO_key__name maps to "key_name" (literal underscore)
    # rather than the default "key.name" (nested dot). Single underscore still maps to dot.
    _ESCAPED_UNDERSCORE = "__"

    def __init__(self, config_path: Optional[str] = None):
        self._data: Dict[str, Any] = {}
        if config_path:
            self.load(config_path)
        self._load_env_overrides()

    def load(self, path: str) -> None:
        # Issue #2600: Report JSON parse failures with path context
        try:
            with open(path) as f:
                raw = f.read()
            self._data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise ConfigParseError(
                path,
                f"JSON parse error at line {e.lineno}, column {e.colno}: {e.msg}"
            ) from e
        except FileNotFoundError:
            raise ConfigParseError(path, "File not found")
        except PermissionError:
            raise ConfigParseError(path, "Permission denied")

    def _load_env_overrides(self) -> None:
        prefix = "AO_"
        for key, value in os.environ.items():
            if key.startswith(prefix):
                config_key = key[len(prefix):].lower()
                # Issue #2588: Support literal underscores in override keys
                # Double underscore (__) is treated as a literal underscore
                # Single underscore is treated as a dot (nested key)
                config_key = self._env_key_to_config_key(config_key)
                self._set_nested(config_key, value)

    def _env_key_to_config_key(self, env_key: str) -> str:
        """Convert environment variable key to config key.

        Rules:
        - Double underscore (__) → literal underscore in key name
        - Single underscore (_) → dot separator (nested key)
        Example: AO_server__host → server_host (flat key with underscore)
                 AO_server_host → server.host (nested key)
        """
        # First, replace double underscores with a placeholder
        placeholder = "\x00UNDERSCORE\x00"
        result = env_key.replace(self._ESCAPED_UNDERSCORE, placeholder)
        # Then replace single underscores with dots
        result = result.replace("_", ".")
        # Finally, restore literal underscores
        result = result.replace(placeholder, "_")
        return result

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
