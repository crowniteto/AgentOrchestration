"""Workflow Manager — Defines and executes multi-step agent workflows."""

from enum import Enum
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4
import logging

logger = logging.getLogger(__name__)


class StepStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"
    ROLLED_BACK = "rolled_back"


class WorkflowStep:
    def __init__(self, name: str, handler: Callable, retries: int = 0,
                 timeout: int = 300, compensating_action: Callable = None):
        self.id = str(uuid4())
        self.name = name
        self.handler = handler
        self.retries = retries
        self.timeout = timeout
        self.compensating_action = compensating_action
        self.status = StepStatus.PENDING
        self.result: Any = None
        self.error: Optional[str] = None


class Workflow:
    def __init__(self, name: str, description: str = "",
                 retention_days: int = None):
        self.id = str(uuid4())
        self.name = name
        self.description = description
        self.steps: List[WorkflowStep] = []
        self._step_map: Dict[str, WorkflowStep] = {}
        self.status = StepStatus.PENDING
        self._rolled_back = False
        # Issue #2544: Validate artifact retention policies
        if retention_days is not None:
            if not isinstance(retention_days, int) or retention_days < 1:
                raise ValueError(
                    f"retention_days must be a positive integer, got {retention_days!r}"
                )
        self.retention_days = retention_days

    def add_step(self, step: WorkflowStep) -> "Workflow":
        self.steps.append(step)
        self._step_map[step.id] = step
        return self

    def get_step(self, step_id: str) -> Optional[WorkflowStep]:
        return self._step_map.get(step_id)


class WorkflowManager:
    def __init__(self):
        self._workflows: Dict[str, Workflow] = {}

    def create_workflow(self, name: str, description: str = "",
                        retention_days: int = None) -> Workflow:
        workflow = Workflow(name, description, retention_days=retention_days)
        self._workflows[workflow.id] = workflow
        return workflow

    def get_workflow(self, workflow_id: str) -> Optional[Workflow]:
        return self._workflows.get(workflow_id)

    def list_workflows(self) -> List[Workflow]:
        return list(self._workflows.values())

    def delete_workflow(self, workflow_id: str) -> bool:
        return self._workflows.pop(workflow_id, None) is not None

    def execute_workflow(self, workflow_id: str) -> bool:
        workflow = self._workflows.get(workflow_id)
        if not workflow:
            return False

        workflow.status = StepStatus.RUNNING
        completed_steps: List[WorkflowStep] = []

        for step in workflow.steps:
            # Issue #2591: Block downstream after partial rollback
            if workflow._rolled_back:
                step.status = StepStatus.SKIPPED
                logger.info(
                    f"Step {step.name} skipped: workflow rolled back after partial compensation"
                )
                continue

            step.status = StepStatus.RUNNING
            try:
                result = step.handler()
                step.result = result
                step.status = StepStatus.COMPLETED
                completed_steps.append(step)
            except Exception as e:
                step.error = str(e)
                step.status = StepStatus.FAILED

                # Attempt compensating actions for completed steps in reverse
                for completed_step in reversed(completed_steps):
                    if completed_step.compensating_action:
                        try:
                            completed_step.compensating_action()
                            completed_step.status = StepStatus.ROLLED_BACK
                            logger.info(
                                f"Compensating action succeeded for step {completed_step.name}"
                            )
                        except Exception as comp_err:
                            logger.warning(
                                f"Compensating action failed for step {completed_step.name}: {comp_err}"
                            )
                            # Partial rollback — mark workflow as rolled back
                            workflow._rolled_back = True
                            workflow.status = StepStatus.FAILED
                            logger.error(
                                f"Partial rollback detected. Blocking downstream steps."
                            )
                            return False

                workflow.status = StepStatus.FAILED
                return False

        workflow.status = StepStatus.COMPLETED
        return True
