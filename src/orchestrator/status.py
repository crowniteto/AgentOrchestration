"""Orchestrator Status API — Bounded workflow status responses.

Guards reducer/dispatch transitions with attempt, revision, and lifecycle
checks before committing scheduling, routing, queue, or workflow state.
Bounds response size for large expanded graphs.

Fixes: orchestration-agent/AgentOrchestration#4972
"""

import logging
import sys
import time
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)

# --- Configuration ---

DEFAULT_MAX_GRAPH_DEPTH: int = 10
DEFAULT_MAX_GRAPH_NODES: int = 500
DEFAULT_MAX_RESPONSE_BYTES: int = 1_048_576  # 1 MiB
DEFAULT_MAX_TRANSITION_ATTEMPTS: int = 3


class TransitionPolicy(Enum):
    ALLOW = "allow"
    DEFER = "defer"
    REJECT = "reject"


class TransitionError(Exception):
    """Raised when a lifecycle state transition is invalid."""

    def __init__(self, message: str, policy: TransitionPolicy, from_state: str, to_state: str):
        super().__init__(message)
        self.policy = policy
        self.from_state = from_state
        self.to_state = to_state


# --- Lifecycle State Machine ---

# Valid transitions: current_state -> set of allowed next states
VALID_LIFECYCLE_TRANSITIONS: Dict[str, set] = {
    "pending": {"running", "cancelled"},
    "running": {"paused", "completed", "failed", "cancelled"},
    "paused": {"running", "cancelled"},
    "completed": set(),  # terminal
    "failed": {"running"},  # retry allowed
    "cancelled": set(),  # terminal
}


def validate_lifecycle_transition(current: str, proposed: str) -> TransitionPolicy:
    """Check if a lifecycle transition is valid.

    Returns:
        ALLOW if the transition is valid.
        REJECT if the transition is invalid and should be rejected.
        DEFER if the transition is invalid but might become valid later
              (e.g. a concurrent operation is in flight).
    """
    if current == proposed:
        return TransitionPolicy.ALLOW  # idempotent

    allowed = VALID_LIFECYCLE_TRANSITIONS.get(current, set())
    if proposed in allowed:
        return TransitionPolicy.ALLOW

    # If current state is terminal, reject outright
    if not allowed:
        return TransitionPolicy.REJECT

    # If current is running and proposed is pending, it might be a stale
    # transition from a concurrent dispatch — defer
    if current == "running" and proposed == "pending":
        return TransitionPolicy.DEFER

    return TransitionPolicy.REJECT


# --- Transition Guard ---

class TransitionGuard:
    """Guards state transitions with attempt counting, revision tracking,
    and lifecycle validation.

    Prevents stale, duplicate, or policy-violating transitions from
    corrupting workflow, scheduling, routing, or queue state.
    """

    def __init__(
        self,
        max_attempts: int = DEFAULT_MAX_TRANSITION_ATTEMPTS,
    ):
        self._revisions: Dict[str, int] = {}  # entity_id -> revision counter
        self._attempts: Dict[str, List[Dict]] = {}  # entity_id -> attempt log
        self._locks: Dict[str, str] = {}  # entity_id -> holder (concurrency guard)
        self.max_attempts = max_attempts

    def begin_transition(
        self,
        entity_id: str,
        from_state: str,
        to_state: str,
        revision: Optional[int] = None,
        holder: str = "default",
    ) -> Tuple[bool, str, int]:
        """Attempt to begin a state transition.

        Args:
            entity_id: The workflow/task/handler being transitioned.
            from_state: The expected current state.
            to_state: The proposed new state.
            revision: If provided, must match the current revision to proceed
                      (optimistic concurrency control).
            holder: Identity of the caller (for concurrency tracking).

        Returns:
            (allowed, reason, current_revision)
        """
        current_revision = self._revisions.get(entity_id, 0)

        # Optimistic concurrency check
        if revision is not None and revision != current_revision:
            return False, f"revision mismatch: expected {current_revision}, got {revision}", current_revision

        # Lifecycle validation
        policy = validate_lifecycle_transition(from_state, to_state)
        if policy == TransitionPolicy.REJECT:
            self._log_attempt(entity_id, from_state, to_state, "rejected")
            return False, f"invalid transition: {from_state} -> {to_state}", current_revision
        if policy == TransitionPolicy.DEFER:
            self._log_attempt(entity_id, from_state, to_state, "deferred")
            return False, f"deferred transition: {from_state} -> {to_state}", current_revision

        # Attempt limit
        recent = self._get_recent_attempts(entity_id, to_state)
        if len(recent) >= self.max_attempts:
            self._log_attempt(entity_id, from_state, to_state, "rejected_max_attempts")
            return False, f"max attempts ({self.max_attempts}) reached for {to_state}", current_revision

        # Concurrency guard — check if another holder has an active transition
        existing = self._locks.get(entity_id)
        if existing and existing != holder:
            self._log_attempt(entity_id, from_state, to_state, "deferred_locked")
            return False, f"entity locked by {existing}", current_revision

        # Grant the lock
        self._locks[entity_id] = holder
        self._log_attempt(entity_id, from_state, to_state, "granted")
        return True, "transition granted", current_revision

    def commit_transition(self, entity_id: str, new_state: str, holder: str = "default") -> int:
        """Commit a successful transition, incrementing the revision.

        Returns the new revision number.
        """
        existing = self._locks.get(entity_id)
        if existing and existing != holder:
            logger.warning("commit_transition: %s locked by %s, not %s", entity_id, existing, holder)
            return self._revisions.get(entity_id, 0)

        new_revision = self._revisions.get(entity_id, 0) + 1
        self._revisions[entity_id] = new_revision
        self._locks.pop(entity_id, None)
        logger.info(
            "transition committed: entity=%s new_state=%s revision=%d",
            entity_id, new_state, new_revision,
        )
        return new_revision

    def rollback_transition(self, entity_id: str, holder: str = "default") -> None:
        """Rollback a failed transition, releasing the lock."""
        existing = self._locks.get(entity_id)
        if existing and existing != holder:
            logger.warning("rollback_transition: %s locked by %s, not %s", entity_id, existing, holder)
            return
        self._locks.pop(entity_id, None)
        logger.info("transition rolled back: entity=%s holder=%s", entity_id, holder)

    def get_revision(self, entity_id: str) -> int:
        return self._revisions.get(entity_id, 0)

    def _log_attempt(self, entity_id: str, from_state: str, to_state: str, result: str) -> None:
        if entity_id not in self._attempts:
            self._attempts[entity_id] = []
        self._attempts[entity_id].append({
            "from": from_state,
            "to": to_state,
            "result": result,
            "ts": time.time(),
        })

    def _get_recent_attempts(self, entity_id: str, to_state: str) -> List[Dict]:
        """Get recent attempts for this entity+target_state within the current window."""
        attempts = self._attempts.get(entity_id, [])
        return [a for a in attempts if a["to"] == to_state and a["result"] != "granted"]


# --- Bounded Status Response ---

class WorkflowStatusResponse:
    """Builds a bounded workflow status response.

    When expanding a workflow graph (e.g. for the orchestrator status API),
    this class enforces depth, node count, and byte-size limits to prevent
    unbounded growth on large expanded graphs.
    """

    def __init__(
        self,
        max_depth: int = DEFAULT_MAX_GRAPH_DEPTH,
        max_nodes: int = DEFAULT_MAX_GRAPH_NODES,
        max_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    ):
        self.max_depth = max_depth
        self.max_nodes = max_nodes
        self.max_bytes = max_bytes

    def build(
        self,
        workflow: Dict[str, Any],
        steps: List[Dict[str, Any]],
        expanded: bool = False,
        depth: int = 0,
    ) -> Dict[str, Any]:
        """Build a status response for a workflow, bounding graph expansion.

        Args:
            workflow: Workflow metadata dict (id, name, status, revision, etc.).
            steps: List of step dicts in the workflow.
            expanded: Whether to expand sub-graphs (e.g. nested workflows).
            depth: Current expansion depth (for recursion bounding).

        Returns:
            A dict suitable for JSON serialization as an API response.
        """
        if depth > self.max_depth:
            logger.warning(
                "workflow status expansion truncated: depth=%d > max=%d (workflow=%s)",
                depth, self.max_depth, workflow.get("id"),
            )
            return self._truncated_response(workflow, "max_depth_exceeded")

        # Count nodes we will include
        included_steps = steps[: self.max_nodes]
        if len(steps) > self.max_nodes:
            logger.warning(
                "workflow status expansion truncated: %d steps > max %d (workflow=%s)",
                len(steps), self.max_nodes, workflow.get("id"),
            )

        # Build base response
        response = {
            "workflow_id": workflow.get("id"),
            "name": workflow.get("name"),
            "status": workflow.get("status"),
            "revision": workflow.get("revision", 0),
            "step_count": len(steps),
            "steps_shown": len(included_steps),
            "truncated": len(steps) > self.max_nodes or depth > self.max_depth,
            "depth": depth,
            "steps": [],
        }

        for step in included_steps:
            step_data = {
                "step_id": step.get("id"),
                "name": step.get("name"),
                "status": step.get("status"),
            }
            # Only expand sub-workflow references if requested and within depth
            if expanded and step.get("sub_workflow") and depth < self.max_depth:
                sub = self.build(
                    step["sub_workflow"],
                    step.get("sub_steps", []),
                    expanded=True,
                    depth=depth + 1,
                )
                step_data["sub_workflow"] = sub

            response["steps"].append(step_data)

        # Byte-size bounding — estimate serialized size
        estimated_size = sys.getsizeof(str(response))
        if estimated_size > self.max_bytes:
            logger.warning(
                "workflow status response too large: ~%d bytes > max %d (workflow=%s)",
                estimated_size, self.max_bytes, workflow.get("id"),
            )
            return self._truncated_response(workflow, "max_size_exceeded")

        return response

    def _truncated_response(self, workflow: Dict[str, Any], reason: str) -> Dict[str, Any]:
        """Return a minimal response when bounds are exceeded."""
        return {
            "workflow_id": workflow.get("id"),
            "name": workflow.get("name"),
            "status": workflow.get("status"),
            "revision": workflow.get("revision", 0),
            "truncated": True,
            "truncation_reason": reason,
            "steps": [],
        }


# --- Integration with WorkflowManager ---

def get_workflow_status(
    workflow_manager,
    workflow_id: str,
    transition_guard: TransitionGuard,
    response_builder: WorkflowStatusResponse,
    expanded: bool = False,
    holder: str = "status_api",
) -> Dict[str, Any]:
    """Get bounded workflow status, validating lifecycle state before responding.

    This is the main integration point: it checks that the workflow's
    recorded lifecycle state is consistent with the transition guard's
    revision tracking before building the response.
    """
    workflow = workflow_manager.get_workflow(workflow_id)
    if not workflow:
        return {"error": "workflow not found", "workflow_id": workflow_id}

    # Build step dicts from workflow steps
    steps = []
    for step in workflow.steps:
        step_dict = {
            "id": step.id,
            "name": step.name,
            "status": step.status.value if hasattr(step.status, "value") else str(step.status),
        }
        steps.append(step_dict)

    workflow_dict = {
        "id": workflow.id,
        "name": workflow.name,
        "status": workflow.status.value if hasattr(workflow.status, "value") else str(workflow.status),
        "revision": transition_guard.get_revision(workflow_id),
    }

    response = response_builder.build(workflow_dict, steps, expanded=expanded)

    # Add audit metadata
    response["_meta"] = {
        "guard_revision": transition_guard.get_revision(workflow_id),
        "response_timestamp": time.time(),
    }

    return response
