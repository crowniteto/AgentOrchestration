"""SDK decorators with sync function support and retry count validation.

Fixes:
- Issue #1145: Handle sync task functions explicitly — developer ergonomics
- Issue #2324: Validate task retry counts — decorator guardrails
"""

import asyncio
import functools
from typing import Any, Callable, Dict, Optional


class InvalidRetryCountError(ValueError):
    """Raised when a task decorator receives an invalid retry count."""
    def __init__(self, retries, reason: str):
        self.retries = retries
        super().__init__(
            f"Invalid retry count {retries!r}: {reason}. "
            f"Retries must be an integer between 0 and 100."
        )


MAX_RETRIES = 100


def _validate_retries(retries) -> int:
    """Validate and normalize the retries parameter.

    Args:
        retries: The retry count to validate.

    Returns:
        The validated integer retry count.

    Raises:
        InvalidRetryCountError: If retries is not a valid non-negative integer <= MAX_RETRIES.
    """
    if not isinstance(retries, int) or isinstance(retries, bool):
        raise InvalidRetryCountError(
            retries,
            f"must be an integer, got {type(retries).__name__}"
        )
    if retries < 0:
        raise InvalidRetryCountError(
            retries,
            "must be non-negative"
        )
    if retries > MAX_RETRIES:
        raise InvalidRetryCountError(
            retries,
            f"must be <= {MAX_RETRIES} to prevent runaway retry loops"
        )
    return retries


def task(name: Optional[str] = None, retries: int = 0, timeout: int = 300):
    """Decorator for marking a method as an agent task handler.

    Supports both async (coroutine) and sync (regular) functions.
    Sync functions are automatically run in a thread executor so they
    integrate properly with the async runtime and respect timeout.

    Validates retry count at decoration time to catch configuration
    errors early, before tasks are dispatched.

    Args:
        name: Optional task name. Defaults to function name.
        retries: Number of retry attempts on failure. Must be 0-100.
        timeout: Maximum execution time in seconds.

    Raises:
        InvalidRetryCountError: If retries is not a valid integer in [0, 100].
    """
    validated_retries = _validate_retries(retries)

    def decorator(func: Callable) -> Callable:
        func.__task_config__ = {
            "name": name or func.__name__,
            "retries": validated_retries,
            "timeout": timeout,
        }

        is_coroutine = asyncio.iscoroutinefunction(func)

        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            task_name = name or func.__name__
            last_error = None
            for attempt in range(validated_retries + 1):
                try:
                    if is_coroutine:
                        result = await asyncio.wait_for(
                            func(*args, **kwargs),
                            timeout=timeout,
                        )
                    else:
                        # Run sync function in a thread executor so it
                        # integrates with the async loop and respects timeout.
                        loop = asyncio.get_running_loop()
                        result = await asyncio.wait_for(
                            loop.run_in_executor(None, functools.partial(func, *args, **kwargs)),
                            timeout=timeout,
                        )
                    return result
                except asyncio.TimeoutError:
                    last_error = TimeoutError(
                        f"Task {task_name} timed out after {timeout}s on attempt {attempt + 1}"
                    )
                except Exception as e:
                    last_error = e
            raise last_error

        wrapper.__task_is_sync__ = not is_coroutine
        return wrapper
    return decorator


def agent(name: str, version: str = "1.0.0", description: str = ""):
    """Decorator for marking a class as an agent definition."""
    def decorator(cls: type) -> type:
        cls.__agent_config__ = {
            "name": name,
            "version": version,
            "description": description,
        }
        return cls
    return decorator


def on_event(event_type: str):
    """Decorator for marking a method as an event handler."""
    def decorator(func: Callable) -> Callable:
        func.__event_handler__ = event_type

        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            return await func(*args, **kwargs)

        return wrapper
    return decorator
