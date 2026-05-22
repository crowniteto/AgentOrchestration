"""Task Scheduler — Priority-based task queuing and dispatch."""

import asyncio
import heapq
import time
from typing import Any, Dict, List, Optional, Set
from uuid import uuid4
import logging

logger = logging.getLogger(__name__)


class PriorityQueue:
    def __init__(self):
        self._queue = []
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


class TaskScheduler:
    def __init__(self):
        self._queues: Dict[str, PriorityQueue] = {}
        self._scheduled: Dict[str, Dict] = {}  # Issue #2583: store task dicts
        self._in_flight: Dict[str, Dict] = {}
        self._completed: Set[str] = set()  # Issue #2608: track completed task IDs
        self._max_retries = 3

    def enqueue(self, task: Dict, queue: str = "default", priority: int = 0) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        task["enqueued_at"] = time.time()
        task["retries"] = 0

        if queue not in self._queues:
            self._queues[queue] = PriorityQueue()
        self._queues[queue].push(task, priority)
        return task_id

    def schedule(self, task: Dict, delay: float, queue: str = "default", priority: int = 0) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        task["priority"] = priority
        task["queue"] = queue
        # Issue #2583: Store full task metadata so delayed jobs are clearly separated
        self._scheduled[task_id] = {
            "task": task,
            "ready_at": time.time() + delay,
            "queue": queue,
            "priority": priority,
        }
        return task_id

    async def dequeue(self, queue: str = "default", timeout: float = 1.0) -> Optional[Dict]:
        now = time.time()
        # Issue #2583: Only promote scheduled tasks that are actually ready
        ready_ids = [tid for tid, meta in self._scheduled.items()
                     if meta["ready_at"] <= now]
        for tid in ready_ids:
            meta = self._scheduled.pop(tid)
            task = meta["task"]
            task["enqueued_at"] = time.time()
            task["retries"] = 0
            if queue not in self._queues:
                self._queues[queue] = PriorityQueue()
            self._queues[queue].push(task, meta["priority"])

        if queue in self._queues and len(self._queues[queue]) > 0:
            task = self._queues[queue].pop()
            if task:
                # Issue #2608: Prevent worker heartbeat from reviving completed runs
                if task["id"] in self._completed:
                    logger.warning(
                        f"Task {task['id']} already completed — skipping revival"
                    )
                    # Try next task instead
                    return await self.dequeue(queue, timeout=0)
                self._in_flight[task["id"]] = task
                return task
        return None

    def complete(self, task_id: str) -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            # Issue #2608: Mark as completed so heartbeat cannot revive it
            self._completed.add(task_id)
            return True
        return False

    def fail(self, task_id: str, queue: str = "default") -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            task["retries"] += 1
            if task["retries"] < self._max_retries:
                self.enqueue(task, queue, priority=task.get("priority", 0))
                return True
        return False

    # Issue #2572: Validate batch acknowledgement ownership
    def complete_batch(self, task_ids: List[str], worker_id: str) -> Dict[str, bool]:
        """Complete multiple tasks, validating each belongs to the given worker.

        Returns a dict mapping task_id -> success (True if owned and completed,
        False if not owned or already completed).
        """
        results = {}
        for task_id in task_ids:
            task = self._in_flight.get(task_id)
            if task is None:
                logger.warning(
                    f"Batch ack: task {task_id} not in flight — skipping"
                )
                results[task_id] = False
                continue
            owner = task.get("worker_id")
            if owner is not None and owner != worker_id:
                logger.warning(
                    f"Batch ack: task {task_id} owned by {owner}, not {worker_id} — rejected"
                )
                results[task_id] = False
                continue
            self.complete(task_id)
            results[task_id] = True
        return results
