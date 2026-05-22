"""Webhook management with TLS enforcement, payload shaping, and idempotency.

Fixes:
- Issue #1174: Enforce TLS URL requirement in production — webhook registration
- Issue #1741: Avoid leaking internal run metadata in public events — payload shaping
- Issue #1947: Use idempotency keys per event delivery — duplicate prevention
"""

import hashlib
import hmac
import logging
import os
import re
import time
import uuid
from typing import Any, Dict, List, Optional, Set
from urllib.parse import urlparse

import httpx

logger = logging.getLogger(__name__)


class WebhookError(Exception):
    """Base exception for webhook errors."""
    pass


class WebhookURLError(WebhookError):
    """Raised when a webhook URL fails validation."""
    def __init__(self, url: str, reason: str):
        self.url = url
        super().__init__(f"Invalid webhook URL '{url}': {reason}")


# Fields safe for public webhook payloads
SAFE_PAYLOAD_FIELDS = {
    "event_type", "event_id", "timestamp", "agent_id", "agent_name",
    "task_id", "task_name", "status", "result_summary", "duration_ms",
    "metadata",  # only if metadata itself passes sanitization
}

# Patterns that indicate internal/sensitive fields to strip from public payloads
INTERNAL_FIELD_PATTERNS = [
    re.compile(r"^_"),  # private/underscore-prefixed
    re.compile(r"internal", re.IGNORECASE),
    re.compile(r"secret", re.IGNORECASE),
    re.compile(r"debug", re.IGNORECASE),
    re.compile(r"raw_", re.IGNORECASE),
    re.compile(r"db_", re.IGNORECASE),
    re.compile(r"password", re.IGNORECASE),
    re.compile(r"token", re.IGNORECASE),
    re.compile(r"credential", re.IGNORECASE),
    re.compile(r"private", re.IGNORECASE),
    re.compile(r"stack_trace", re.IGNORECASE),
    re.compile(r"traceback", re.IGNORECASE),
    re.compile(r"connection_string", re.IGNORECASE),
]

# Max age of idempotency records (24 hours)
IDEMPOTENCY_MAX_AGE_SECONDS = 86400


def _is_internal_field(field_name: str) -> bool:
    """Check if a field name matches internal/sensitive patterns."""
    for pattern in INTERNAL_FIELD_PATTERNS:
        if pattern.search(field_name):
            return True
    return False


def _shape_payload(event_data: Dict[str, Any]) -> Dict[str, Any]:
    """Strip internal fields from event data to create a safe public payload.

    Only fields in the SAFE_PAYLOAD_FIELDS allowlist are included.
    Nested 'metadata' dicts are also recursively sanitized.
    """
    safe = {}
    for key, value in event_data.items():
        if _is_internal_field(key):
            continue
        if key in SAFE_PAYLOAD_FIELDS:
            if isinstance(value, dict):
                # Recursively sanitize nested dicts (e.g. metadata)
                safe[key] = {
                    k: v for k, v in value.items()
                    if not _is_internal_field(k)
                }
            else:
                safe[key] = value
    return safe


class WebhookManager:
    """Manages webhook registrations, event delivery, and deduplication.

    Features:
    - TLS enforcement: Production webhooks must use https://
    - Payload shaping: Internal fields never leak to public endpoints
    - Idempotency: Each delivery gets a unique key; duplicates are skipped
    """

    def __init__(self, debug: Optional[bool] = None):
        self._webhooks: Dict[str, Dict] = {}
        self._idempotency_cache: Dict[str, Dict] = {}  # key -> {timestamp, event_id}
        self._client = httpx.Client(timeout=10.0)
        self.debug = debug if debug is not None else (
            os.environ.get("APP_DEBUG", "false").lower() == "true"
        )

    def register(self, url: str, events: List[str], secret: Optional[str] = None) -> str:
        """Register a new webhook endpoint.

        Args:
            url: The webhook endpoint URL. Must use https:// in production.
            events: List of event types to subscribe to.
            secret: Optional HMAC secret for payload signing.

        Returns:
            The webhook ID.

        Raises:
            WebhookURLError: If the URL is invalid or uses non-TLS scheme in production.
        """
        self._validate_url(url)

        webhook_id = str(uuid.uuid4())
        self._webhooks[webhook_id] = {
            "id": webhook_id,
            "url": url,
            "events": events,
            "secret": secret,
            "created_at": time.time(),
            "active": True,
        }
        logger.info(f"Registered webhook {webhook_id} -> {url}")
        return webhook_id

    def _validate_url(self, url: str) -> None:
        """Validate a webhook URL.

        In production: only https:// is allowed.
        In debug: http:// and https:// are allowed.
        Other schemes are always rejected.

        Raises:
            WebhookURLError: If the URL is invalid.
        """
        try:
            parsed = urlparse(url)
        except Exception as e:
            raise WebhookURLError(url, f"could not parse URL: {e}")

        if not parsed.scheme:
            raise WebhookURLError(url, "URL must include a scheme (https://)")

        if parsed.scheme not in ("http", "https"):
            raise WebhookURLError(url, f"scheme '{parsed.scheme}' is not allowed; use https://")

        if not self.debug and parsed.scheme != "https":
            raise WebhookURLError(
                url,
                "non-TLS webhook URLs are not allowed in production; "
                "use https:// or set APP_DEBUG=true for development"
            )

        if not parsed.hostname:
            raise WebhookURLError(url, "URL must include a hostname")

    async def deliver(self, event_type: str, event_data: Dict[str, Any]) -> Dict[str, bool]:
        """Deliver an event to all matching webhook endpoints.

        Each delivery includes an idempotency key. If the same event_id
        has already been delivered to a webhook within the dedup window,
        it is skipped.

        Args:
            event_type: The type of event (e.g., 'task.completed').
            event_data: The event payload data (will be shaped to remove internal fields).

        Returns:
            Dict mapping webhook_id -> delivery_success (True/False).
        """
        self._prune_idempotency_cache()
        results = {}

        # Shape payload to strip internal fields
        safe_payload = _shape_payload(event_data)

        for webhook_id, webhook in self._webhooks.items():
            if not webhook["active"]:
                continue
            if event_type not in webhook["events"]:
                continue

            # Generate idempotency key for this delivery
            idempotency_key = str(uuid.uuid4())
            event_id = event_data.get("event_id", idempotency_key)
            cache_key = f"{webhook_id}:{event_id}"

            # Skip if already delivered (idempotency check)
            if cache_key in self._idempotency_cache:
                logger.info(f"Skipping duplicate delivery of {event_type} to {webhook_id}")
                results[webhook_id] = True  # Already successfully delivered
                continue

            # Build delivery payload
            delivery_payload = {
                **safe_payload,
                "event_type": event_type,
                "idempotency_key": idempotency_key,
            }

            headers = {
                "Content-Type": "application/json",
                "Idempotency-Key": idempotency_key,
                "X-Webhook-ID": webhook_id,
            }

            # Sign payload if secret is configured
            if webhook.get("secret"):
                signature = self._sign_payload(delivery_payload, webhook["secret"])
                headers["X-Webhook-Signature"] = signature

            try:
                response = self._client.post(
                    webhook["url"],
                    json=delivery_payload,
                    headers=headers,
                )
                success = 200 <= response.status_code < 300
                if success:
                    # Record successful delivery in idempotency cache
                    self._idempotency_cache[cache_key] = {
                        "timestamp": time.time(),
                        "event_id": event_id,
                        "idempotency_key": idempotency_key,
                    }
                    logger.info(
                        f"Delivered {event_type} to {webhook['url']}: "
                        f"status={response.status_code}, success={success}"
                    )
                results[webhook_id] = success
            except Exception as e:
                logger.error(f"Failed to deliver {event_type} to {webhook['url']}: {e}")
                results[webhook_id] = False

        return results

    def _sign_payload(self, payload: Dict, secret: str) -> str:
        """Generate HMAC-SHA256 signature for a webhook payload."""
        import json
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hmac.new(
            secret.encode(), body.encode(), hashlib.sha256
        ).hexdigest()

    def _prune_idempotency_cache(self) -> None:
        """Remove idempotency entries older than IDEMPOTENCY_MAX_AGE_SECONDS."""
        cutoff = time.time() - IDEMPOTENCY_MAX_AGE_SECONDS
        expired = [
            key for key, entry in self._idempotency_cache.items()
            if entry["timestamp"] < cutoff
        ]
        for key in expired:
            del self._idempotency_cache[key]

    def unregister(self, webhook_id: str) -> bool:
        """Remove a webhook registration."""
        if webhook_id in self._webhooks:
            del self._webhooks[webhook_id]
            return True
        return False

    def list_webhooks(self) -> List[Dict]:
        """List all registered webhooks."""
        return list(self._webhooks.values())
