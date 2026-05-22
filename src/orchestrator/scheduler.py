"""Task scheduler with priority-class fairness budgets.

Fixes:
- Issue #2190: Separate fairness budgets by priority class — urgent workflow lanes
"""

import heapq
import time
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple
from uuid import uuid4


class PriorityQueue:
    def __init__(self):
        self._queue: List[Tuple[int, int, Any]] = []
        self._counter = 0

    def push(self, item: Any, priority: int = 0) -> None:
        heapq.heappush(self._queue, (-priority, self._counter, item))
        self._counter += 1

    def pop(self) -> Optional[Any]:
        if self._queue:
            return heapq.heappop(self._queue)[2]
        return None

    def peek(self) -> Optional[Any]:
        if self._queue:
            return self._queue[0][2]
        return None

    def __len__(self) -> int:
        return len(self._queue)


class FairnessBudget:
    """Per-priority-class fairness budget.

    Each class gets a maximum number of dispatches within a time window.
    When a class exhausts its budget, lower-priority classes get a chance
    to run, preventing starvation.
    """

    DEFAULT_BUDGETS = {
        "urgent": {"max_dispatches": 80, "window_seconds": 60},
        "normal": {"max_dispatches": 60, "window_seconds": 60},
        "low": {"max_dispatches": 40, "window_seconds": 60},
    }

    def __init__(self, budgets: Optional[Dict] = None):
        self._budgets = budgets or self.DEFAULT_BUDGETS.copy()
        self._dispatch_log: Dict[str, List[float]] = defaultdict(list)

    def priority_class(self, priority: int) -> str:
        """Map numeric priority to a class name."""
        if priority >= 8:
            return "urgent"
        elif priority >= 3:
            return "normal"
        else:
            return "low"

    def can_dispatch(self, priority: int) -> bool:
        """Check if the given priority class has budget remaining."""
        cls = self.priority_class(priority)
        now = time.time()
        budget = self._budgets.get(cls, self._budgets["normal"])
        window = budget["window_seconds"]
        max_disp = budget["max_dispatches"]

        # Prune old entries
        self._dispatch_log[cls] = [t for t in self._dispatch_log[cls] if now - t < window]

        return len(self._dispatch_log[cls]) < max_disp

    def record_dispatch(self, priority: int) -> None:
        """Record a dispatch for the given priority."""
        cls = self.priority_class(priority)
        self._dispatch_log[cls].append(time.time())

    def remaining(self, priority: int) -> int:
        """Return remaining dispatches for this priority's class."""
        cls = self.priority_class(priority)
        now = time.time()
        budget = self._budgets.get(cls, self._budgets["normal"])
        window = budget["window_seconds"]
        max_disp = budget["max_dispatches"]

        self._dispatch_log[cls] = [t for t in self._dispatch_log[cls] if now - t < window]
        return max(0, max_disp - len(self._dispatch_log[cls]))


class TaskScheduler:
    def __init__(self, fairness_budgets: Optional[Dict] = None):
        self._queues: Dict[str, PriorityQueue] = {}
        self._scheduled: Dict[str, float] = {}
        self._in_flight: Dict[str, Dict] = {}
        self._max_retries = 3
        self._fairness = FairnessBudget(budgets=fairness_budgets)

    def enqueue(self, task: Dict, queue: str = "default", priority: int = 0) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        task["enqueued_at"] = time.time()
        task["retries"] = 0
        task["priority"] = priority

        if queue not in self._queues:
            self._queues[queue] = PriorityQueue()
        self._queues[queue].push(task, priority)
        return task_id

    def schedule(self, task: Dict, delay: float, queue: str = "default", priority: int = 0) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        self._scheduled[task_id] = time.time() + delay
        return task_id

    async def dequeue(self, queue: str = "default", timeout: float = 1.0) -> Optional[Dict]:
        """Dequeue the next task, respecting fairness budgets.

        If the highest-priority task's class has exhausted its budget,
        lower-priority tasks from other classes get a chance to run.
        """
        # Check for scheduled tasks that are ready
        now = time.time()
        expired = [tid for tid, t in self._scheduled.items() if t <= now]
        for tid in expired:
            task = self._scheduled.pop(tid)
            if task:
                self.enqueue(task, queue)

        if queue not in self._queues or len(self._queues[queue]) == 0:
            return None

        # Try to find a task whose priority class has budget
        # First pass: try the top of the queue
        pq = self._queues[queue]
        if pq.peek() is not None:
            candidate = pq.peek()
            priority = candidate.get("priority", 0)
            if self._fairness.can_dispatch(priority):
                task = pq.pop()
                if task:
                    self._fairness.record_dispatch(priority)
                    self._in_flight[task["id"]] = task
                    return task

        # Second pass: drain items from the queue looking for any
        # task whose class has remaining budget
        skipped = []
        result = None
        while len(pq) > 0:
            task = pq.pop()
            priority = task.get("priority", 0)
            if self._fairness.can_dispatch(priority):
                self._fairness.record_dispatch(priority)
                self._in_flight[task["id"]] = task
                result = task
                break
            else:
                skipped.append((task, priority))

        # Re-insert skipped items (preserving their relative order)
        for task, priority in skipped:
            pq.push(task, priority)

        return result

    def complete(self, task_id: str) -> bool:
        return self._in_flight.pop(task_id, None) is not None

    def fail(self, task_id: str, queue: str = "default") -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            task["retries"] += 1
            if task["retries"] < self._max_retries:
                self.enqueue(task, queue, priority=task.get("priority", 0))
                return True
        return False

    def fairness_remaining(self, priority: int) -> int:
        """Public API: check remaining budget for a priority class."""
        return self._fairness.remaining(priority)
