"""SLA tracking for agent message delivery.

In-memory tracker that monitors request-to-completion latency,
detects deadline violations, and reports percentile metrics.
Useful for ensuring AI agents respond within expected timeframes.
"""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass, field
from typing import Any


@dataclass
class _TrackedRequest:
    """Internal record of a tracked request."""

    request_id: str
    deadline_seconds: float
    start_time: float
    completed_time: float | None = None

    @property
    def elapsed(self) -> float:
        end = self.completed_time or time.monotonic()
        return end - self.start_time

    @property
    def is_completed(self) -> bool:
        return self.completed_time is not None

    @property
    def is_violated(self) -> bool:
        return self.elapsed > self.deadline_seconds and not self.is_completed


@dataclass
class SLAViolation:
    """A request that exceeded its deadline."""

    request_id: str
    deadline_seconds: float
    elapsed_seconds: float
    exceeded_by: float


@dataclass
class SLAMetrics:
    """Aggregate delivery time metrics."""

    total_tracked: int
    total_completed: int
    total_violations: int
    avg_seconds: float
    p50_seconds: float
    p95_seconds: float
    p99_seconds: float


class SLATracker:
    """Monitors message delivery times and detects SLA violations.

    Tracks requests from submission to completion. If a request
    is not completed within its deadline, it is flagged as a violation.

    Usage:
        tracker = SLATracker()

        # When sending a request
        tracker.track_request("req-123", deadline_seconds=30.0)

        # When the response arrives
        tracker.record_completion("req-123")

        # Check for problems
        violations = tracker.check_violations()
        metrics = tracker.get_metrics()
    """

    def __init__(self, max_history: int = 10000) -> None:
        self._requests: dict[str, _TrackedRequest] = {}
        self._completed: list[float] = []  # completion times for metrics
        self._max_history = max_history

    def track_request(self, request_id: str, deadline_seconds: float) -> None:
        """Start tracking a request.

        Args:
            request_id: Unique identifier for the request.
            deadline_seconds: Maximum acceptable delivery time.
        """
        self._requests[request_id] = _TrackedRequest(
            request_id=request_id,
            deadline_seconds=deadline_seconds,
            start_time=time.monotonic(),
        )

    def record_completion(self, request_id: str) -> float | None:
        """Mark a request as completed.

        Args:
            request_id: The request to mark as complete.

        Returns:
            The elapsed time in seconds, or None if the request was not tracked.
        """
        tracked = self._requests.get(request_id)
        if tracked is None:
            return None

        tracked.completed_time = time.monotonic()
        elapsed = tracked.elapsed

        self._completed.append(elapsed)
        if len(self._completed) > self._max_history:
            self._completed = self._completed[-self._max_history :]

        return elapsed

    def check_violations(self) -> list[SLAViolation]:
        """Return all currently active SLA violations.

        A violation is a request that has not been completed
        and whose elapsed time exceeds its deadline.

        Returns:
            List of SLAViolation objects.
        """
        violations = []
        for tracked in self._requests.values():
            if tracked.is_violated:
                elapsed = tracked.elapsed
                violations.append(
                    SLAViolation(
                        request_id=tracked.request_id,
                        deadline_seconds=tracked.deadline_seconds,
                        elapsed_seconds=elapsed,
                        exceeded_by=elapsed - tracked.deadline_seconds,
                    )
                )
        return violations

    def get_metrics(self) -> SLAMetrics:
        """Compute aggregate delivery time metrics.

        Metrics are based on completed requests only.

        Returns:
            SLAMetrics with avg, p50, p95, p99 delivery times.
        """
        total_tracked = len(self._requests)
        total_completed = len(self._completed)
        total_violations = len(self.check_violations())

        if not self._completed:
            return SLAMetrics(
                total_tracked=total_tracked,
                total_completed=0,
                total_violations=total_violations,
                avg_seconds=0.0,
                p50_seconds=0.0,
                p95_seconds=0.0,
                p99_seconds=0.0,
            )

        sorted_times = sorted(self._completed)
        n = len(sorted_times)

        def percentile(data: list[float], pct: float) -> float:
            idx = int(pct / 100.0 * (len(data) - 1))
            return data[idx]

        return SLAMetrics(
            total_tracked=total_tracked,
            total_completed=total_completed,
            total_violations=total_violations,
            avg_seconds=statistics.mean(sorted_times),
            p50_seconds=percentile(sorted_times, 50),
            p95_seconds=percentile(sorted_times, 95),
            p99_seconds=percentile(sorted_times, 99),
        )

    def cleanup_completed(self, max_age_seconds: float = 3600.0) -> int:
        """Remove completed requests older than max_age_seconds.

        Args:
            max_age_seconds: Remove completed entries older than this.

        Returns:
            Number of entries cleaned up.
        """
        now = time.monotonic()
        to_remove = []
        for req_id, tracked in self._requests.items():
            if tracked.is_completed:
                age = now - tracked.completed_time
                if age > max_age_seconds:
                    to_remove.append(req_id)

        for req_id in to_remove:
            del self._requests[req_id]

        return len(to_remove)

    def cancel_request(self, request_id: str) -> bool:
        """Stop tracking a request without marking it complete.

        Args:
            request_id: The request to cancel.

        Returns:
            True if the request was being tracked.
        """
        return self._requests.pop(request_id, None) is not None
