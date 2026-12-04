"""Lane isolation: emergency fixes pass while regular releases stay frozen."""

from __future__ import annotations

import pytest

from tests.helpers import aligned_starts



def test_frozen_regular_denied_but_emergency_allowed(make_app):
    """The exact scenario from the brief: a hole freezes the regular lane while
    an incident-scoped emergency release is still allowed."""
    h = make_app(emergency_window_seconds=600)
    # A hole freezes the regular lane.  Emergency is judged on its own short
    # window (bucket * 2 = 600s), which we report clean.
    dropped = h.starts[2]  # past settle grace -> permanent hole
    h.fill(starts=[b for b in h.starts if b != dropped])
    urgent_start = aligned_starts(h.cfg.emergency_window_seconds, h.cfg.bucket_seconds, h.now)[0]
    h.app.ingest({"service": "checkout", "bucket_start": urgent_start, "kind": "total", "value": 1000})
    h.app.ingest({"service": "checkout", "bucket_start": urgent_start, "kind": "bad", "value": 0})

    regular = h.release(lane="regular")
    regular_decision = h.app.decide_release(regular["id"], {})["decision"]
    assert regular_decision["status"] == "denied"
    assert regular_decision["reason"].startswith("data_holes")

    emergency = h.release(lane="emergency", version="hotfix", incident_id="INC-42")
    emergency_decision = h.app.decide_release(emergency["id"], {})["decision"]
    # Emergency has its own (clean) short window and full coverage.
    assert emergency_decision["status"] == "allowed"
    assert emergency_decision["reason"] == "emergency_clean_window"
    # Different lane, judged over the short emergency window.
    assert emergency_decision["lane"] == "emergency"
    assert emergency_decision["budget"]["window_seconds"] == h.cfg.emergency_window_seconds


def test_emergency_does_not_unfreeze_regular(make_app):
    """Allowing an emergency release must leave the regular release denied."""
    h = make_app(emergency_window_seconds=600)
    dropped = h.starts[2]
    h.fill(starts=[b for b in h.starts if b != dropped])
    regular = h.release()
    h.app.decide_release(regular["id"], {})
    hotspot = h.release(lane="emergency", incident_id="INC-1")
    h.app.decide_release(hotspot["id"], {})

    fresh_regular = h.release(version="next")
    assert h.app.decide_release(fresh_regular["id"], {})["decision"]["status"] == "denied"
    # And the original regular release is still denied on re-evaluation.
    again = h.app.decide_release(regular["id"], {"reevaluate": True})["decision"]
    assert again["status"] == "denied"


def test_emergency_requires_incident(make_app):
    h = make_app(emergency_window_seconds=600)
    h.fill()
    with pytest.raises(Exception) as exc:
        h.release(lane="emergency")
    assert "incident" in str(exc.value).lower()


def test_emergency_rejects_dirty_window(make_app):
    h = make_app(emergency_window_seconds=600)
    h.fill()
    h.app.ingest({"service": "checkout", "bucket_start": h.starts[-1], "kind": "bad", "value": 1})
    emergency = h.release(lane="emergency", incident_id="INC-9")
    decision = h.app.decide_release(emergency["id"], {})["decision"]
    assert decision["status"] == "denied"
    assert "emergency_errors" in decision["reason"]


def test_emergency_requires_full_coverage(make_app):
    h = make_app(emergency_window_seconds=600, window_seconds=600)
    # One emergency-window bucket never arrives: coverage is incomplete.
    h.fill(starts=[b for b in h.starts if b != h.starts[0]])
    emergency = h.release(lane="emergency", incident_id="INC-3")
    decision = h.app.decide_release(emergency["id"], {})["decision"]
    assert decision["status"] == "denied"
    assert "emergency_data_incomplete" in decision["reason"]


def test_superseded_decision_cannot_drive_executor(make_app):
    """A regular decision allowed at t0 is superseded when the budget later
    fails; the stale task must refuse to reach the executor."""
    h = make_app(
        emergency_window_seconds=600, auto_dispatch=False,
        transport=lambda *a: (503, {"error": "executor_unavailable"}),
    )
    h.fill()
    release = h.release()
    first = h.app.decide_release(release["id"], {}, dispatch=True)
    assert first["decision"]["status"] == "allowed"
    assert first["dispatch"]["ok"] is False  # parked, queued for retry
    task_id = first["dispatch"]["task_id"]
    assert h.store.get_task(task_id)["state"] == "queued"

    # Budget now fails, and the release is re-evaluated -> prior decision superseded.
    h.app.ingest({"service": "checkout", "bucket_start": h.starts[-1], "kind": "bad", "value": 50})
    second = h.app.decide_release(release["id"], {"reevaluate": True}, dispatch=True)
    assert second["decision"]["status"] == "denied"

    from gate.model import ConflictError

    with pytest.raises(ConflictError) as exc:
        h.app.retry_task(task_id)
    assert exc.value.code == "decision_not_effective"
    # The stale task is cancelled, never dispatched.
    assert h.store.get_task(task_id)["state"] == "cancelled"


def test_emergency_task_carries_emergency_action(make_app):
    h = make_app(emergency_window_seconds=600, transport=lambda url, payload, timeout: (200, {"outcome": "applied", "record": payload}))
    h.fill()
    emergency = h.release(lane="emergency", incident_id="INC-7")
    result = h.app.decide_release(emergency["id"], {}, dispatch=True)
    assert result["decision"]["status"] == "allowed"
    assert result["dispatch"]["dispatched"] is True
    task = h.store.get_task(result["dispatch"]["task_id"])
    assert task["detail"]["command"]["action"] == "deploy-emergency"
    assert task["detail"]["command"]["lane"] == "emergency"
    assert task["detail"]["command"]["release_id"] == emergency["id"]
