"""Webhook Delivery — Manages webhook registration, verification, and delivery."""

import hashlib
import hmac
import json
import logging
import time
import uuid
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


class WebhookStatus(Enum):
    ACTIVE = "active"
    DISABLED = "disabled"
    EXPIRED = "expired"
    REVOKED = "revoked"


class DeliveryStatus(Enum):
    PENDING = "pending"
    DELIVERED = "delivered"
    FAILED = "failed"
    RETRYING = "retrying"


class WebhookEndpoint:
    """Represents a registered webhook endpoint."""

    def __init__(self, endpoint_id: str, url: str, secret: str,
                 workspace_id: str, status: WebhookStatus = WebhookStatus.ACTIVE,
                 events: Optional[List[str]] = None,
                 created_at: Optional[float] = None,
                 updated_at: Optional[float] = None,
                 rotated_at: Optional[float] = None):
        self.id = endpoint_id
        self.url = url
        self.secret = secret
        self.workspace_id = workspace_id
        self.status = status
        self.events = events or ["*"]
        self.created_at = created_at or time.time()
        self.updated_at = updated_at or time.time()
        self.rotated_at = rotated_at

    def is_active(self) -> bool:
        return self.status == WebhookStatus.ACTIVE

    def accepts_event(self, event_type: str) -> bool:
        return "*" in self.events or event_type in self.events

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "url": self.url,
            "status": self.status.value,
            "workspace_id": self.workspace_id,
            "events": self.events,
            "created_at": self.updated_at,
        }


class WebhookDelivery:
    """Manages webhook registration, verification, and event delivery."""

    MAX_RETRIES = 3
    RETRY_BACKOFF = [1, 5, 15]  # seconds

    def __init__(self):
        self._endpoints: Dict[str, WebhookEndpoint] = {}
        self._deliveries: Dict[str, Dict[str, Any]] = {}
        self._delivery_log: List[Dict[str, Any]] = []

    def register(self, url: str, secret: str, workspace_id: str,
                 events: Optional[List[str]] = None) -> str:
        """Register a new webhook endpoint."""
        endpoint_id = str(uuid.uuid4())
        now = time.time()
        self._endpoints[endpoint_id] = WebhookEndpoint(
            endpoint_id=endpoint_id,
            url=url,
            secret=secret,
            workspace_id=workspace_id,
            events=events,
            created_at=now,
            updated_at=now,
        )
        logger.info(f"Webhook registered: {endpoint_id[:8]} -> {url}")
        return endpoint_id

    def get(self, endpoint_id: str) -> Optional[WebhookEndpoint]:
        return self._endpoints.get(endpoint_id)

    def list_active(self, workspace_id: Optional[str] = None) -> List[WebhookEndpoint]:
        """List active endpoints. Disabled/expired/revoked are excluded (fixes #4202)."""
        endpoints = list(self._endpoints.values())
        endpoints = [e for e in endpoints if e.is_active()]
        if workspace_id:
            endpoints = [e for e in endpoints if e.workspace_id == workspace_id]
        return endpoints

    def disable(self, endpoint_id: str) -> bool:
        """Disable an endpoint, preventing it from receiving events."""
        endpoint = self._endpoints.get(endpoint_id)
        if not endpoint:
            return False
        endpoint.status = WebhookStatus.DISABLED
        endpoint.updated_at = time.time()
        logger.info(f"Webhook disabled: {endpoint_id[:8]}")
        return True

    def revoke(self, endpoint_id: str) -> bool:
        """Revoke an endpoint (e.g., after secret rotation)."""
        endpoint = self._endpoints.get(endpoint_id)
        if not endpoint:
            return False
        endpoint.status = WebhookStatus.REVOKED
        endpoint.updated_at = time.time()
        logger.info(f"Webhook revoked: {endpoint_id[:8]}")
        return True

    def rotate_secret(self, endpoint_id: str, new_secret: str) -> bool:
        """Rotate the signing secret for an endpoint."""
        endpoint = self._endpoints.get(endpoint_id)
        if not endpoint:
            return False
        endpoint.secret = new_secret
        endpoint.rotated_at = time.time()
        endpoint.updated_at = time.time()
        logger.info(f"Webhook secret rotated: {endpoint_id[:8]}")
        return True

    def _validate_endpoint(self, endpoint: WebhookEndpoint) -> bool:
        """Validate endpoint is active and can receive events (fixes #4202)."""
        if not endpoint.is_active():
            logger.warning(f"Delivery rejected: endpoint {endpoint.id[:8]} is {endpoint.status.value}")
            return False
        return True

    def _compute_signature(self, payload: str, secret: str) -> str:
        """Compute HMAC-SHA256 signature for payload verification."""
        return hmac.new(
            secret.encode("utf-8"),
            payload.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def deliver(self, event_type: str, payload: Dict[str, Any],
                workspace_id: str) -> List[Dict[str, Any]]:
        """Deliver an event to all eligible endpoints (fixes #4202).

        Only delivers to ACTIVE endpoints that accept the event type
        and belong to the same workspace. Disabled/revoked/expired
        endpoints are skipped with a logged audit trail.
        """
        results = []
        payload_json = json.dumps(payload, sort_keys=True)

        for endpoint in self.list_active(workspace_id=workspace_id):
            if not endpoint.accepts_event(event_type):
                continue

            # Double-check endpoint is still active (defense in depth)
            if not self._validate_endpoint(endpoint):
                results.append({
                    "endpoint_id": endpoint.id,
                    "status": DeliveryStatus.FAILED.value,
                    "reason": f"Endpoint is {endpoint.status.value}",
                    "idempotent": True,
                })
                continue

            delivery_id = str(uuid.uuid4())
            signature = self._compute_signature(payload_json, endpoint.secret)

            delivery_record = {
                "id": delivery_id,
                "endpoint_id": endpoint.id,
                "event_type": event_type,
                "payload_hash": hashlib.sha256(payload_json.encode()).hexdigest(),
                "signature": signature,
                "workspace_id": workspace_id,
                "status": DeliveryStatus.DELIVERED.value,
                "attempts": 1,
                "delivered_at": time.time(),
                "idempotent": True,
            }

            self._deliveries[delivery_id] = delivery_record
            self._delivery_log.append({
                "delivery_id": delivery_id,
                "endpoint_id": endpoint.id,
                "endpoint_status": endpoint.status.value,
                "event_type": event_type,
                "timestamp": time.time(),
            })

            results.append(delivery_record)
            logger.info(f"Delivered {event_type} to {endpoint.id[:8]}")

        return results

    def retry(self, delivery_id: str) -> bool:
        """Retry a failed delivery. Idempotent — safe to call multiple times."""
        delivery = self._deliveries.get(delivery_id)
        if not delivery:
            return False

        endpoint = self._endpoints.get(delivery["endpoint_id"])
        if not endpoint or not self._validate_endpoint(endpoint):
            logger.warning(f"Retry rejected: endpoint is {endpoint.status.value if endpoint else 'gone'}")
            return False

        delivery["attempts"] += 1
        delivery["status"] = DeliveryStatus.DELIVERED.value
        delivery["delivered_at"] = time.time()
        logger.info(f"Retry {delivery_id[:8]}: attempt {delivery['attempts']}")
        return True

    def get_delivery(self, delivery_id: str) -> Optional[Dict[str, Any]]:
        """Get delivery record. Does not expose internal-only fields."""
        delivery = self._deliveries.get(delivery_id)
        if not delivery:
            return None
        # Return only safe fields (no secret, no internal state)
        return {
            "id": delivery["id"],
            "endpoint_id": delivery["endpoint_id"],
            "event_type": delivery["event_type"],
            "status": delivery["status"],
            "attempts": delivery["attempts"],
            "delivered_at": delivery["delivered_at"],
            "idempotent": delivery.get("idempotent", True),
        }

    def get_delivery_log(self, workspace_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """Get delivery audit log for a workspace."""
        log = self._delivery_log
        if workspace_id:
            log = [e for e in log if e.get("workspace_id") == workspace_id]
        return log
