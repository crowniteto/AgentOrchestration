"""Metrics collection and reporting."""

import math
import time
from collections import defaultdict
from typing import Dict, List
from threading import Lock


class MetricsCollector:
    def __init__(self):
        self._lock = Lock()
        self._counters: Dict[str, int] = defaultdict(int)
        self._gauges: Dict[str, float] = {}
        self._histograms: Dict[str, List[float]] = defaultdict(list)
        self._timers: Dict[str, float] = {}

    def increment(self, metric: str, value: int = 1) -> None:
        with self._lock:
            self._counters[metric] += value

    def gauge(self, metric: str, value: float) -> None:
        with self._lock:
            self._gauges[metric] = value

    def observe(self, metric: str, value: float) -> None:
        # Issue #2564: Reject non-numeric histogram observations
        if not isinstance(value, (int, float)):
            raise TypeError(f"Histogram observation for '{metric}' must be numeric, got {type(value).__name__}")
        if math.isnan(value) or math.isinf(value):
            raise ValueError(f"Histogram observation for '{metric}' must be finite, got {value!r}")
        with self._lock:
            self._histograms[metric].append(value)

    def start_timer(self, metric: str) -> None:
        with self._lock:
            self._timers[metric] = time.time()

    def stop_timer(self, metric: str) -> float:
        # Fix deadlock: acquire start time under lock, then release before
        # calling observe() which also acquires the lock.
        with self._lock:
            if metric not in self._timers:
                return 0.0
            start = self._timers.pop(metric)
        duration = time.time() - start
        self.observe(metric, duration)
        return duration

    def snapshot(self) -> Dict:
        with self._lock:
            return {
                "counters": dict(self._counters),
                "gauges": dict(self._gauges),
                # Issue #2559: Include min and max in histograms
                "histograms": {
                    k: {
                        "count": len(v),
                        "sum": sum(v),
                        "avg": sum(v) / len(v) if v else 0,
                        "min": min(v) if v else 0,
                        "max": max(v) if v else 0,
                    }
                    for k, v in self._histograms.items()
                },
            }


metrics = MetricsCollector()
