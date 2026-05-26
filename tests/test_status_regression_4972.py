"""Regression tests for #4972: Bound workflow status response size.

Covers:
- Lifecycle transition validation (allow, reject, defer)
- TransitionGuard attempt counting, revision tracking, concurrency
- WorkflowStatusResponse bounding (depth, nodes, bytes)
- Integration: get_workflow_status with real WorkflowManager
"""

import time
import pytest

from src.orchestrator.status import (
    DEFAULT_MAX_GRAPH_DEPTH,
    DEFAULT_MAX_GRAPH_NODES,
    DEFAULT_MAX_RESPONSE_BYTES,
    TransitionGuard,
    TransitionPolicy,
    TransitionError,
    WorkflowStatusResponse,
    validate_lifecycle_transition,
    get_workflow_status,
)
from src.orchestrator.workflow import Workflow, WorkflowStep, WorkflowManager, StepStatus


# --- Lifecycle Transition Validation ---

class TestValidateLifecycleTransition:
    def test_valid_transitions(self):
        assert validate_lifecycle_transition("pending", "running") == TransitionPolicy.ALLOW
        assert validate_lifecycle_transition("running", "paused") == TransitionPolicy.ALLOW
        assert validate_lifecycle_transition("running", "completed") == TransitionPolicy.ALLOW
        assert validate_lifecycle_transition("running", "failed") == TransitionPolicy.ALLOW
        assert validate_lifecycle_transition("paused", "running") == TransitionPolicy.ALLOW
        assert validate_lifecycle_transition("failed", "running") == TransitionPolicy.ALLOW  # retry

    def test_idempotent_transition(self):
        assert validate_lifecycle_transition("running", "running") == TransitionPolicy.ALLOW

    def test_invalid_transition_rejected(self):
        assert validate_lifecycle_transition("pending", "completed") == TransitionPolicy.REJECT
        assert validate_lifecycle_transition("completed", "running") == TransitionPolicy.REJECT
        assert validate_lifecycle_transition("cancelled", "running") == TransitionPolicy.REJECT

    def test_stale_running_to_pending_deferred(self):
        """Large expanded graphs: a stale dispatch from running->pending is deferred."""
        assert validate_lifecycle_transition("running", "pending") == TransitionPolicy.DEFER

    def test_terminal_states_have_no_outgoing(self):
        assert validate_lifecycle_transition("completed", "pending") == TransitionPolicy.REJECT
        assert validate_lifecycle_transition("cancelled", "failed") == TransitionPolicy.REJECT


# --- TransitionGuard ---

class TestTransitionGuard:
    def test_grant_valid_transition(self):
        guard = TransitionGuard()
        allowed, reason, rev = guard.begin_transition("wf-1", "pending", "running")
        assert allowed is True
        assert "granted" in reason
        assert rev == 0

    def test_commit_increments_revision(self):
        guard = TransitionGuard()
        guard.begin_transition("wf-1", "pending", "running")
        new_rev = guard.commit_transition("wf-1", "running")
        assert new_rev == 1
        assert guard.get_revision("wf-1") == 1

    def test_rollback_releases_lock(self):
        guard = TransitionGuard()
        guard.begin_transition("wf-1", "pending", "running", holder="agent-A")
        guard.rollback_transition("wf-1", holder="agent-A")
        # Should be able to begin again
        allowed, _, _ = guard.begin_transition("wf-1", "pending", "running", holder="agent-B")
        assert allowed is True

    def test_reject_invalid_transition(self):
        guard = TransitionGuard()
        allowed, reason, _ = guard.begin_transition("wf-1", "pending", "completed")
        assert allowed is False
        assert "invalid" in reason

    def test_defer_stale_transition(self):
        guard = TransitionGuard()
        allowed, reason, _ = guard.begin_transition("wf-1", "running", "pending")
        assert allowed is False
        assert "deferred" in reason

    def test_revision_mismatch_rejected(self):
        """Optimistic concurrency: stale revision is rejected."""
        guard = TransitionGuard()
        guard.begin_transition("wf-1", "pending", "running")
        guard.commit_transition("wf-1", "running")  # rev -> 1

        allowed, reason, rev = guard.begin_transition("wf-1", "running", "paused", revision=0)
        assert allowed is False
        assert "revision mismatch" in reason
        assert rev == 1

    def test_max_attempts_enforced(self):
        """After max_attempts failed tries for the same target, reject."""
        guard = TransitionGuard(max_attempts=2)
        # Two failed attempts for running->completed (invalid from running if not allowed — but it IS allowed)
        # Let's use an invalid target instead
        guard.begin_transition("wf-1", "pending", "completed")  # 1
        allowed2, _, _ = guard.begin_transition("wf-1", "pending", "completed")  # 2
        assert allowed2 is False  # still invalid, but not max-attempts yet for this path
        # The guard tracks non-granted attempts per (entity, to_state)
        # Third call should hit max_attempts
        # Actually let's test with valid transitions that keep failing via concurrency
        guard2 = TransitionGuard(max_attempts=2)
        guard2._locks["wf-2"] = "other-holder"
        guard2.begin_transition("wf-2", "pending", "running", holder="me")  # 1st fail (locked)
        guard2.begin_transition("wf-2", "pending", "running", holder="me")  # 2nd fail (locked)
        allowed3, reason3, _ = guard2.begin_transition("wf-2", "pending", "running", holder="me")
        assert allowed3 is False
        assert "max attempts" in reason3

    def test_concurrency_lock_prevents_double_commit(self):
        """Two holders cannot both begin a transition on the same entity."""
        guard = TransitionGuard()
        guard.begin_transition("wf-1", "pending", "running", holder="agent-A")
        allowed, reason, _ = guard.begin_transition("wf-1", "pending", "running", holder="agent-B")
        assert allowed is False
        assert "locked" in reason

    def test_holder_can_reacquire_after_rollback(self):
        guard = TransitionGuard()
        guard.begin_transition("wf-1", "pending", "running", holder="agent-A")
        guard.rollback_transition("wf-1", holder="agent-A")
        allowed, _, _ = guard.begin_transition("wf-1", "pending", "running", holder="agent-A")
        assert allowed is True

    def test_commit_by_wrong_holder_is_noop(self):
        guard = TransitionGuard()
        guard.begin_transition("wf-1", "pending", "running", holder="agent-A")
        rev = guard.commit_transition("wf-1", "running", holder="agent-B")
        assert rev == 0  # revision unchanged


# --- WorkflowStatusResponse Bounding ---

class TestWorkflowStatusResponse:
    def _make_workflow(self, n_steps=5):
        return {
            "id": "wf-test",
            "name": "Test Workflow",
            "status": "running",
            "revision": 3,
        }

    def _make_steps(self, n=5):
        return [{"id": f"step-{i}", "name": f"Step {i}", "status": "completed"} for i in range(n)]

    def test_basic_response(self):
        builder = WorkflowStatusResponse()
        resp = builder.build(self._make_workflow(), self._make_steps(3))
        assert resp["workflow_id"] == "wf-test"
        assert resp["steps_shown"] == 3
        assert resp["truncated"] is False

    def test_node_limit_truncation(self):
        builder = WorkflowStatusResponse(max_nodes=3)
        resp = builder.build(self._make_workflow(), self._make_steps(10))
        assert resp["steps_shown"] == 3
        assert resp["truncated"] is True
        assert len(resp["steps"]) == 3

    def test_depth_limit_truncation(self):
        builder = WorkflowStatusResponse(max_depth=2)
        # Create a deeply nested sub-workflow
        deep_wf = self._make_workflow()
        deep_wf["id"] = "wf-deep"
        steps = [{
            "id": "step-nested",
            "name": "Nested",
            "status": "running",
            "sub_workflow": deep_wf,
            "sub_steps": self._make_steps(2),
        }]
        # depth=3 should exceed max_depth=2
        resp = builder.build(self._make_workflow(), steps, expanded=True, depth=3)
        assert resp["truncated"] is True
        assert resp["truncation_reason"] == "max_depth_exceeded"

    def test_expanded_subworkflow(self):
        builder = WorkflowStatusResponse(max_depth=3)
        sub_wf = {"id": "wf-sub", "name": "Sub", "status": "pending", "revision": 0}
        steps = [{
            "id": "step-sub",
            "name": "Sub Step",
            "status": "pending",
            "sub_workflow": sub_wf,
            "sub_steps": [{"id": "ss-1", "name": "Inner", "status": "pending"}],
        }]
        resp = builder.build(self._make_workflow(), steps, expanded=True, depth=0)
        assert "sub_workflow" in resp["steps"][0]

    def test_byte_size_truncation(self):
        """With a very low byte limit, even a small response gets truncated."""
        builder = WorkflowStatusResponse(max_bytes=100)
        resp = builder.build(self._make_workflow(), self._make_steps(50))
        assert resp["truncated"] is True
        assert resp["truncation_reason"] == "max_size_exceeded"

    def test_truncated_response_no_private_data(self):
        """Truncated responses must not leak runtime data."""
        builder = WorkflowStatusResponse(max_nodes=0)
        resp = builder.build(
            {"id": "wf-x", "name": "X", "status": "running", "revision": 1, "secret": "nope"},
            self._make_steps(1),
        )
        # The truncated response should only contain safe fields
        assert "secret" not in resp
        assert resp["workflow_id"] == "wf-x"


# --- Integration: get_workflow_status with WorkflowManager ---

class TestGetWorkflowStatusIntegration:
    def test_basic_status(self):
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Integration Test")
        step = WorkflowStep("s1", handler=lambda: None)
        wf.add_step(step)

        guard = TransitionGuard()
        builder = WorkflowStatusResponse()
        resp = get_workflow_status(mgr, wf.id, guard, builder)

        assert resp["workflow_id"] == wf.id
        assert resp["name"] == "Integration Test"
        assert resp["status"] == "pending"
        assert resp["_meta"]["guard_revision"] == 0

    def test_status_after_transition(self):
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Post-Transition")
        step = WorkflowStep("s1", handler=lambda: None)
        wf.add_step(step)

        guard = TransitionGuard()
        builder = WorkflowStatusResponse()

        # Simulate a committed transition
        allowed, _, _ = guard.begin_transition(wf.id, "pending", "running")
        assert allowed is True
        guard.commit_transition(wf.id, "running")
        wf.status = StepStatus.RUNNING

        resp = get_workflow_status(mgr, wf.id, guard, builder)
        assert resp["status"] == "running"
        assert resp["_meta"]["guard_revision"] == 1

    def test_not_found_workflow(self):
        mgr = WorkflowManager()
        guard = TransitionGuard()
        builder = WorkflowStatusResponse()
        resp = get_workflow_status(mgr, "nonexistent", guard, builder)
        assert "error" in resp
        assert resp["workflow_id"] == "nonexistent"

    def test_expanded_large_graph(self):
        """Large expanded graphs path: many steps should be bounded."""
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Large Graph")
        for i in range(100):
            wf.add_step(WorkflowStep(f"s-{i}", handler=lambda: None))

        guard = TransitionGuard()
        builder = WorkflowStatusResponse(max_nodes=10)
        resp = get_workflow_status(mgr, wf.id, guard, builder, expanded=True)

        assert resp["step_count"] == 100
        assert resp["steps_shown"] == 10
        assert resp["truncated"] is True


# --- Deterministic Regression: Large Expanded Graphs Trigger ---

class TestRegression4972:
    """Regression test: the large expanded graphs path is exercised while
    an agent run, task, or handler is changing lifecycle state.

    Previously: bound workflow status response size was not enforced,
    so the component accepted a stale, duplicate, or policy-violating
    transition.

    Now: the TransitionGuard + WorkflowStatusResponse enforce bounds
    and reject/defer invalid transitions.
    """

    def test_concurrent_state_change_while_expanding(self):
        """Simulate a concurrent lifecycle change during status expansion.

        An agent run is in RUNNING state. A stale dispatch tries to
        transition it to PENDING (stale). The guard defers it.
        Meanwhile, the status API builds a bounded response.
        """
        guard = TransitionGuard()
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Concurrent Test")
        for i in range(20):
            wf.add_step(WorkflowStep(f"s-{i}", handler=lambda: None))

        # Agent run is running
        guard.begin_transition(wf.id, "pending", "running")
        guard.commit_transition(wf.id, "running")
        wf.status = StepStatus.RUNNING

        # Stale dispatch arrives: running -> pending (DEFERRED)
        allowed, reason, rev = guard.begin_transition(wf.id, "running", "pending")
        assert allowed is False
        assert "deferred" in reason

        # Status API still works and returns bounded response
        builder = WorkflowStatusResponse(max_nodes=5)
        resp = get_workflow_status(mgr, wf.id, guard, builder, expanded=True)
        assert resp["status"] == "running"
        assert resp["_meta"]["guard_revision"] == 1
        assert resp["steps_shown"] == 5
        assert resp["truncated"] is True

        # The workflow state is preserved — not corrupted
        assert wf.status == StepStatus.RUNNING

    def test_duplicate_transition_rejected_by_revision(self):
        """A duplicate transition (same revision) is rejected after commit."""
        guard = TransitionGuard()
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Dup Test")
        wf.add_step(WorkflowStep("s1", handler=lambda: None))

        # First transition succeeds
        guard.begin_transition(wf.id, "pending", "running", revision=0)
        guard.commit_transition(wf.id, "running")
        wf.status = StepStatus.RUNNING

        # Duplicate with stale revision is rejected
        allowed, reason, _ = guard.begin_transition(wf.id, "pending", "running", revision=0)
        assert allowed is False
        assert "revision mismatch" in reason

    def test_policy_violating_transition_preserves_state(self):
        """A policy-violating transition (completed->running) must not change state."""
        guard = TransitionGuard()
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Policy Test")
        wf.add_step(WorkflowStep("s1", handler=lambda: None))

        # Move to completed
        guard.begin_transition(wf.id, "pending", "running")
        guard.commit_transition(wf.id, "running")
        wf.status = StepStatus.RUNNING
        guard.begin_transition(wf.id, "running", "completed")
        guard.commit_transition(wf.id, "completed")
        wf.status = StepStatus.COMPLETED

        # Invalid: completed -> running
        allowed, reason, _ = guard.begin_transition(wf.id, "completed", "running")
        assert allowed is False

        # State is preserved
        assert wf.status == StepStatus.COMPLETED
        assert guard.get_revision(wf.id) == 2

    def test_logs_and_audit_without_private_data(self):
        """Status responses include audit metadata but no private runtime data."""
        guard = TransitionGuard()
        mgr = WorkflowManager()
        wf = mgr.create_workflow("Audit Test")
        wf.add_step(WorkflowStep("s1", handler=lambda: None))

        guard.begin_transition(wf.id, "pending", "running")
        guard.commit_transition(wf.id, "running")

        builder = WorkflowStatusResponse()
        resp = get_workflow_status(mgr, wf.id, guard, builder)

        # Audit metadata present
        assert "_meta" in resp
        assert "guard_revision" in resp["_meta"]
        assert "response_timestamp" in resp["_meta"]

        # No private runtime data leaked
        for key in resp:
            assert key != "secret"
            assert "token" not in key.lower()
            assert "credential" not in key.lower()
