"""Tests for webhook delivery with disabled endpoint handling (#4202)."""
import pytest
from src.orchestrator.webhook import (
    WebhookDelivery, WebhookStatus, DeliveryStatus,
)


class TestWebhookRegistration:
    def setup_method(self):
        self.wh = WebhookDelivery()

    def test_register_endpoint(self):
        eid = self.wh.register("https://example.com/hook", "secret123", "ws-1")
        assert eid is not None
        ep = self.wh.get(eid)
        assert ep is not None
        assert ep.url == "https://example.com/hook"
        assert ep.status == WebhookStatus.ACTIVE

    def test_list_active_endpoints(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1")
        active = self.wh.list_active()
        assert len(active) == 2

    def test_list_active_excludes_disabled(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1")
        self.wh.disable(e2)
        active = self.wh.list_active()
        assert len(active) == 1
        assert active[0].id == e1


class TestWebhookDisable:
    def setup_method(self):
        self.wh = WebhookDelivery()

    def test_disable_endpoint(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        assert self.wh.disable(eid) is True
        ep = self.wh.get(eid)
        assert ep.status == WebhookStatus.DISABLED

    def test_disable_nonexistent(self):
        assert self.wh.disable("nonexistent") is False

    def test_revoke_endpoint(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        assert self.wh.revoke(eid) is True
        ep = self.wh.get(eid)
        assert ep.status == WebhookStatus.REVOKED


class TestWebhookDelivery4202:
    """Core fix: disabled endpoints must NOT receive queued events."""

    def setup_method(self):
        self.wh = WebhookDelivery()

    def test_deliver_to_active_endpoint(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert len(results) == 1
        assert results[0]["status"] == "delivered"

    def test_disabled_endpoint_receives_no_events(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1")
        self.wh.disable(e2)
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert len(results) == 1
        assert results[0]["endpoint_id"] == e1

    def test_revoked_endpoint_receives_no_events(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1")
        self.wh.revoke(e2)
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert len(results) == 1

    def test_workspace_isolation(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-2")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert len(results) == 1
        assert results[0]["endpoint_id"] == e1

    def test_delivery_is_idempotent(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert results[0]["idempotent"] is True

    def test_delivery_record_no_internal_fields(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        delivery = self.wh.get_delivery(results[0]["id"])
        assert delivery is not None
        assert "secret" not in delivery
        assert "payload_hash" not in delivery
        assert "signature" not in delivery

    def test_retry_rejected_for_disabled_endpoint(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        delivery_id = results[0]["id"]
        # Now disable the endpoint
        self.wh.disable(eid)
        # Retry should fail because endpoint is disabled
        assert self.wh.retry(delivery_id) is False

    def test_retry_rejected_for_revoked_endpoint(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        delivery_id = results[0]["id"]
        self.wh.revoke(eid)
        assert self.wh.retry(delivery_id) is False

    def test_retry_success_for_active_endpoint(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        delivery_id = results[0]["id"]
        assert self.wh.retry(delivery_id) is True
        delivery = self.wh.get_delivery(delivery_id)
        assert delivery["attempts"] == 2

    def test_no_delivery_when_all_endpoints_disabled(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1")
        self.wh.disable(e1)
        self.wh.disable(e2)
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert len(results) == 0

    def test_event_type_filtering(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1", events=["task.completed"])
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1", events=["task.failed"])
        results = self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        assert len(results) == 1
        assert results[0]["endpoint_id"] == e1

    def test_secret_rotation(self):
        eid = self.wh.register("https://a.com/hook", "s1", "ws-1")
        assert self.wh.rotate_secret(eid, "new-secret") is True
        ep = self.wh.get(eid)
        assert ep.secret == "new-secret"
        assert ep.rotated_at is not None


class TestWebhookDeliveryAuditTrail:
    def setup_method(self):
        self.wh = WebhookDelivery()

    def test_delivery_log_records_decisions(self):
        e1 = self.wh.register("https://a.com/hook", "s1", "ws-1")
        e2 = self.wh.register("https://b.com/hook", "s2", "ws-1")
        self.wh.disable(e2)
        self.wh.deliver("task.completed", {"task_id": "t1"}, "ws-1")
        log = self.wh.get_delivery_log()
        # Should have one entry for the successful delivery
        assert len(log) >= 1
        assert log[0]["event_type"] == "task.completed"
