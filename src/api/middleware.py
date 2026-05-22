"""API middleware with exception sanitization.

Fixes:
- Issue #1618/#1775: Sanitize exception detail before JSON serialization — error middleware
"""

import re
import time
import logging
from typing import Callable, Dict, Any, Optional
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response, JSONResponse
import os

logger = logging.getLogger(__name__)

# Patterns that indicate sensitive data in error messages
SENSITIVE_PATTERNS = [
    re.compile(r'(password|passwd|pwd)\s*[=:]\s*\S+', re.IGNORECASE),
    re.compile(r'(token|api.key|secret|credential)\s*[=:]\s*\S+', re.IGNORECASE),
    re.compile(r'(authorization)\s*[=:]\s*bearer\s+\S+', re.IGNORECASE),
    re.compile(r'/home/[^/\s]+', re.IGNORECASE),  # Home directory paths
    re.compile(r'/etc/[^/\s]+', re.IGNORECASE),  # System paths
    re.compile(r'0x[0-9a-fA-F]{8,}'),  # Memory addresses
]

# Generic error messages for production
GENERIC_ERRORS = {
    "ValueError": "The request contained an invalid value.",
    "TypeError": "The request contained an invalid type.",
    "KeyError": "A required field was missing from the request.",
    "PermissionError": "You do not have permission to perform this action.",
    "FileNotFoundError": "The requested resource was not found.",
    "TimeoutError": "The operation timed out.",
    "ConnectionError": "A connection error occurred.",
}


def sanitize_error_detail(message: str) -> str:
    """Remove sensitive information from error messages."""
    sanitized = message
    for pattern in SENSITIVE_PATTERNS:
        sanitized = pattern.sub("[REDACTED]", sanitized)
    return sanitized


class ErrorMiddleware(BaseHTTPMiddleware):
    """Middleware that catches unhandled exceptions and returns sanitized JSON errors.

    In production (APP_DEBUG != "true"), only generic error types and messages
    are returned. In debug mode, more detail is included but still sanitized.
    """

    def __init__(self, app, debug: bool = False):
        super().__init__(app)
        self.debug = debug or os.environ.get("APP_DEBUG", "false").lower() == "true"

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        try:
            return await call_next(request)
        except Exception as exc:
            logger.exception(f"Unhandled exception on {request.method} {request.url.path}")

            error_type = type(exc).__name__
            raw_message = str(exc)

            if self.debug:
                # Debug mode: include sanitized detail
                safe_message = sanitize_error_detail(raw_message)
                detail = {
                    "type": error_type,
                    "message": safe_message,
                    "path": request.url.path,
                }
            else:
                # Production: generic message only
                safe_message = GENERIC_ERRORS.get(error_type, "An internal error occurred.")
                detail = {
                    "type": error_type,
                    "message": safe_message,
                }

            return JSONResponse(
                status_code=500,
                content={"error": detail},
            )


class AuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        if request.url.path.startswith("/api/v2") and request.url.path != "/api/v2/auth/token":
            token = request.headers.get("Authorization", "")
            if not token.startswith("Bearer "):
                return Response(status_code=401, content="Unauthorized")
        return await call_next(request)


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, max_requests: int = 100, window: int = 60):
        super().__init__(app)
        self.max_requests = max_requests
        self.window = window
        self._requests = {}

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        client_ip = request.client.host if request.client else "unknown"
        now = time.time()

        if client_ip not in self._requests:
            self._requests[client_ip] = []

        self._requests[client_ip] = [t for t in self._requests[client_ip] if now - t < self.window]

        if len(self._requests[client_ip]) >= self.max_requests:
            return Response(status_code=429, content="Too many requests")

        self._requests[client_ip].append(now)
        return await call_next(request)


class LoggingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        start = time.time()
        response = await call_next(request)
        duration = time.time() - start
        logger.info(f"{request.method} {request.url.path} {response.status_code} {duration:.3f}s")
        return response
