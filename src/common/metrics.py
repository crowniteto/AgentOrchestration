"""Metrics collection with type validation and reset support.

Fixes:
- Issue #811: Reject non-numeric gauge values
- Issue #2201: Expose reset for scoped collectors
"""

import time
import numbers
from collections import defaultdict
from typing import Dict, List, Union
from threading import Lock


class GaugeValueError(TypeError):
    """Raised when a non-numeric value is passed to gauge()."""
    pass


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

    def gauge(self, metric: str, value: Union[int, float]) -> None:
        """Record a gauge value. Only numeric types (int, float) are accepted.

        Raises:
            GaugeValueError: If value is not a numeric type (e.g. str, list, None).
        """
        if not isinstance(value, numbers.Number) or isinstance(value, bool):
            raise GaugeValueError(
                f"Gauge '{metric}' received non-numeric value {value!r} "
                f"(type={type(value).__name__}). Only int or float are accepted."
            )
        with self._lock:
            self._gauges[metric] = float(value)

    def observe(self, metric: str, value: float) -> None:
        with self._lock:
            self._histograms[metric].append(value)

    def start_timer(self, metric: str) -> None:
        with self._lock:
            self._timers[metric] = time.time()

    def stop_timer(self, metric: str) -> float:
        with self._lock:
            if metric in self._timers:
                duration = time.time() - self._timers.pop(metric)
                self.observe(metric, duration)
                return duration
        return 0.0

    def reset(self) -> None:
        """Clear all counters, gauges, histograms, and timers under lock.

        This is safe to call from any thread. After reset, the collector
        behaves as if freshly constructed.
        """
        with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._histograms.clear()
            self._timers.clear()

    def snapshot(self) -> Dict:
        with self._lock:
            return {
                "counters": dict(self._counters),
                "gauges": dict(self._gauges),
                "histograms": {k: {"count": len(v), "sum": sum(v), "avg": sum(v) / len(v) if v else 0}
                               for k, v in self._histograms.items()},
            }


metrics = MetricsCollector()
