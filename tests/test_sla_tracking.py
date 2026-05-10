"""Tests for the SLA tracking pattern."""

import time
import pytest
from unittest.mock import patch

from patterns.sla_tracking import SLATracker, SLAViolation, SLAMetrics


class TestSLATracker:
    def test_track_and_complete(self):
        tracker = SLATracker()
        tracker.track_request("req-1", deadline_seconds=10.0)

        elapsed = tracker.record_completion("req-1")
        assert elapsed is not None
        assert elapsed >= 0
        assert elapsed < 1.0  # Should be nearly instant in tests

    def test_record_completion_unknown_request(self):
        tracker = SLATracker()
        result = tracker.record_completion("nonexistent")
        assert result is None

    def test_check_violations_none_when_all_complete(self):
        tracker = SLATracker()
        tracker.track_request("req-1", deadline_seconds=10.0)
        tracker.record_completion("req-1")

        violations = tracker.check_violations()
        assert len(violations) == 0

    def test_check_violations_detects_overdue(self):
        tracker = SLATracker()

        # Use a very short deadline so it expires immediately
        tracker.track_request("req-1", deadline_seconds=0.0)

        # Small sleep to ensure we're past the deadline
        time.sleep(0.01)

        violations = tracker.check_violations()
        assert len(violations) == 1
        assert violations[0].request_id == "req-1"
        assert violations[0].deadline_seconds == 0.0
        assert violations[0].elapsed_seconds > 0
        assert violations[0].exceeded_by > 0

    def test_check_violations_ignores_completed(self):
        tracker = SLATracker()
        tracker.track_request("req-1", deadline_seconds=0.0)
        time.sleep(0.01)
        tracker.record_completion("req-1")

        # Even though it was slow, it's completed so not a violation
        violations = tracker.check_violations()
        assert len(violations) == 0

    def test_check_violations_ignores_within_deadline(self):
        tracker = SLATracker()
        tracker.track_request("req-1", deadline_seconds=999.0)

        violations = tracker.check_violations()
        assert len(violations) == 0

    def test_get_metrics_empty(self):
        tracker = SLATracker()
        metrics = tracker.get_metrics()

        assert metrics.total_tracked == 0
        assert metrics.total_completed == 0
        assert metrics.avg_seconds == 0.0
        assert metrics.p50_seconds == 0.0
        assert metrics.p95_seconds == 0.0
        assert metrics.p99_seconds == 0.0

    def test_get_metrics_with_completions(self):
        tracker = SLATracker()

        # Track and complete several requests
        for i in range(10):
            tracker.track_request(f"req-{i}", deadline_seconds=5.0)

        for i in range(10):
            tracker.record_completion(f"req-{i}")

        metrics = tracker.get_metrics()

        assert metrics.total_tracked == 10
        assert metrics.total_completed == 10
        assert metrics.total_violations == 0
        assert metrics.avg_seconds >= 0
        assert metrics.p50_seconds >= 0
        assert metrics.p95_seconds >= 0
        assert metrics.p99_seconds >= 0

    def test_get_metrics_with_violations(self):
        tracker = SLATracker()

        # One completed, one overdue
        tracker.track_request("fast", deadline_seconds=10.0)
        tracker.record_completion("fast")

        tracker.track_request("slow", deadline_seconds=0.0)
        time.sleep(0.01)

        metrics = tracker.get_metrics()

        assert metrics.total_tracked == 2
        assert metrics.total_completed == 1
        assert metrics.total_violations == 1

    def test_cleanup_completed(self):
        tracker = SLATracker()

        tracker.track_request("req-1", deadline_seconds=5.0)
        tracker.record_completion("req-1")

        # With max_age=0, everything should be cleaned up
        time.sleep(0.01)
        cleaned = tracker.cleanup_completed(max_age_seconds=0.0)
        assert cleaned == 1
        assert "req-1" not in tracker._requests

    def test_cleanup_keeps_recent(self):
        tracker = SLATracker()

        tracker.track_request("req-1", deadline_seconds=5.0)
        tracker.record_completion("req-1")

        # With a large max_age, nothing should be cleaned
        cleaned = tracker.cleanup_completed(max_age_seconds=3600.0)
        assert cleaned == 0
        assert "req-1" in tracker._requests

    def test_cancel_request(self):
        tracker = SLATracker()
        tracker.track_request("req-1", deadline_seconds=5.0)

        result = tracker.cancel_request("req-1")
        assert result is True
        assert "req-1" not in tracker._requests

        # Cancel again returns False
        result = tracker.cancel_request("req-1")
        assert result is False

    def test_max_history_limit(self):
        tracker = SLATracker(max_history=5)

        for i in range(10):
            tracker.track_request(f"req-{i}", deadline_seconds=5.0)
            tracker.record_completion(f"req-{i}")

        assert len(tracker._completed) == 5

    def test_multiple_violations(self):
        tracker = SLATracker()

        tracker.track_request("a", deadline_seconds=0.0)
        tracker.track_request("b", deadline_seconds=0.0)
        tracker.track_request("c", deadline_seconds=999.0)  # Not violated

        time.sleep(0.01)

        violations = tracker.check_violations()
        violated_ids = {v.request_id for v in violations}
        assert "a" in violated_ids
        assert "b" in violated_ids
        assert "c" not in violated_ids
