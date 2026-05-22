"""API route definitions."""

from fastapi import APIRouter, HTTPException, Depends
from typing import List, Dict, Optional

from src.agent import AgentRegistry, AgentStatus

router = APIRouter()
registry = AgentRegistry()

# Issue #2615: Least-privilege scope definitions
VALID_SCOPES = {
    "operator": ["cancel_own_runs"],
    "admin": ["cancel_own_runs", "cancel_any_run"],
    "owner": ["cancel_own_runs", "cancel_any_run", "manage_scopes"],
}


def _validate_cancel_scope(operator_scope: str, run_owner: str, requester: str) -> bool:
    """Check whether the requester's scope allows cancelling this run.

    - operator: can only cancel their own runs
    - admin/owner: can cancel any run
    """
    allowed = VALID_SCOPES.get(operator_scope, [])
    if "cancel_any_run" in allowed:
        return True
    if "cancel_own_runs" in allowed and run_owner == requester:
        return True
    return False


@router.get("/agents")
async def list_agents(status: Optional[str] = None, group: Optional[str] = None):
    status_filter = AgentStatus(status) if status else None
    return {"agents": registry.list(status=status_filter, group=group)}


@router.post("/agents")
async def register_agent(name: str, agent_type: str, config: Optional[Dict] = None):
    # Issue #2618: Server-side validation for blank agent names
    if not name or not name.strip():
        raise HTTPException(status_code=400, detail="Agent name must not be blank or whitespace-only")
    agent_id = registry.register(name.strip(), agent_type, config)
    return {"agent_id": agent_id, "status": "registered"}


@router.get("/agents/{agent_id}")
async def get_agent(agent_id: str):
    agent = registry.get(agent_id)
    if not agent:
        raise HTTPException(status_code=404, detail="Agent not found")
    return agent


@router.delete("/agents/{agent_id}")
async def delete_agent(agent_id: str):
    if not registry.delete(agent_id):
        raise HTTPException(status_code=404, detail="Agent not found")
    return {"status": "deleted"}


@router.post("/agents/{agent_id}/start")
async def start_agent(agent_id: str):
    if not registry.update_status(agent_id, AgentStatus.RUNNING):
        raise HTTPException(status_code=404, detail="Agent not found")
    return {"status": "started"}


@router.post("/agents/{agent_id}/stop")
async def stop_agent(agent_id: str):
    if not registry.update_status(agent_id, AgentStatus.PAUSED):
        raise HTTPException(status_code=404, detail="Agent not found")
    return {"status": "stopped"}


@router.get("/agents/count")
async def agent_count():
    return {"count": registry.count()}


# Issue #2615: Run cancellation with scope enforcement
@router.post("/runs/{run_id}/cancel")
async def cancel_run(run_id: str, scope: str = "operator", requester: str = None):
    if scope not in VALID_SCOPES:
        raise HTTPException(status_code=400, detail=f"Invalid scope: {scope!r}")
    # In a real implementation, run_owner would come from the run record
    # For now we validate the scope mechanism
    if requester and not _validate_cancel_scope(scope, run_id, requester):
        raise HTTPException(
            status_code=403,
            detail=f"Scope '{scope}' does not permit cancelling run owned by '{run_id}'"
        )
    return {"run_id": run_id, "status": "cancelled", "scope": scope}
