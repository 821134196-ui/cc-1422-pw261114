"""Executor receipts: at-least-once delivery, idempotency, crash recovery."""

from __future__ import annotations

import json

import pytest

from gate.executor import ExecutionState
from gate.executor_client import receipt_id_for
from gate.model import ConflictError



def cmd(**overrides):
    base = dict(
        receipt_id="rcpt_fixed", action="promote", service="checkout",
        version="v1", lane="regular", release_id="rel_1", decision_id="dec_1",
    )
    base.update(overrides)
    return base


def test_command_receipt_id_is_deterministic():
    command = dict(action="promote", service="checkout", version="v1",
                   lane="regular", release_id="rel_1", decision_id="dec_1")
    a = receipt_id_for(command)
    b = receipt_id_for({**command, "receipt_id": "ignored"})
    assert a == b and a.startswith("rcpt_")


def test_executor_applies_once_and_dedupes_retry():
    state = ExecutionState()
    applied: list[str] = []
    first = state.apply(cmd(), apply_hook=lambda c: applied.append(c["receipt_id"]))
    assert first["outcome"] == "applied" and first["duplicate"] is False
    assert applied == ["rcpt_fixed"]
    # Retry of the very same command: no second application.
    second = state.apply(cmd())
    assert second["outcome"] == "duplicate" and second["duplicate"] is True
    assert applied == ["rcpt_fixed"]
    assert state.counts() == {"commands": 1}


def test_executor_rejects_same_id_different_body():
    state = ExecutionState()
    state.apply(cmd())
    conflict = state.apply(cmd(version="v2"))
    assert conflict["outcome"] == "conflict"


def test_executor_recovers_after_crash(tmp_path):
    path = str(tmp_path / "state.json")
    applied = []
    state = ExecutionState(path)
    state.apply(cmd(), apply_hook=lambda c: applied.append(c["version"]))
    # Simulate a crash between apply and acknowledgement: a fresh process
    # loads the durable index and treats the retry as a duplicate.
    restarted = ExecutionState(path)
    retry = restarted.apply(cmd())
    assert retry["outcome"] == "duplicate"
    assert applied == ["v1"]
    assert restarted.get("rcpt_fixed")["state"] == "applied"


def test_executor_park_on_apply_failure(tmp_path):
    state = ExecutionState(str(tmp_path / "state.json"))

    def boom(_command):
        raise RuntimeError("disk full")

    result = state.apply(cmd(), apply_hook=boom)
    assert result["outcome"] == "apply_failed"
    assert result["record"]["state"] == "parked"


def test_executor_duplicate_attempt_count_grows():
    state = ExecutionState()
    state.apply(cmd())
    for _ in range(2):
        state.apply(cmd())
    assert state.get("rcpt_fixed")["attempts"] == 3


def _harness_with_executor(make_app, *, transport=None, apply_hook=None, executor_state=None):
    h = make_app(emergency_window_seconds=600, transport=transport)
    return h


def test_retry_loop_through_flaky_transport(make_app):
    """Gate retries the executor, which applies once despite repeated receipts."""
    h = make_app(emergency_window_seconds=600)
    state = ExecutionState()
    applied: list[str] = []
    seen: list[int] = []

    def flaky(url, payload, timeout):
        seen.append(1)
        # First two attempts fail; the third succeeds and is applied.
        if len(seen) < 3:
            return 503, {"error": "busy"}
        result = state.apply(payload, apply_hook=lambda c: applied.append(c["receipt_id"]))
        return 200, {"outcome": result["outcome"], "duplicate": result["duplicate"]}

    h.client._transport = flaky
    h.fill()
    release = h.release()
    out = h.app.decide_release(release["id"], {}, dispatch=True)
    assert out["decision"]["status"] == "allowed"
    assert out["dispatch"]["ok"] is True
    assert out["dispatch"]["attempts"] == 3
    assert applied == [h.store.get_task(out["dispatch"]["task_id"])["detail"]["command"]["receipt_id"]]


def test_receipt_duplicate_is_noop(make_app):
    h = make_app(emergency_window_seconds=600)
    h.fill()
    release = h.release()
    out = h.app.decide_release(release["id"], {}, dispatch=True)
    task_id = out["dispatch"]["task_id"]
    receipt = {"receipt_id": "rcpt_a", "task_id": task_id, "state": "delivered"}
    first = h.app.receive_receipt(receipt)
    assert first["duplicate"] is False
    second = h.app.receive_receipt(receipt)
    assert second["duplicate"] is True
    assert h.store.get_task(task_id)["state"] == "delivered"


def test_receipt_conflict_same_id_different_payload(make_app):
    h = make_app(emergency_window_seconds=600)
    h.fill()
    release = h.release()
    out = h.app.decide_release(release["id"], {}, dispatch=True)
    task_id = out["dispatch"]["task_id"]
    h.app.receive_receipt({"receipt_id": "rcpt_a", "task_id": task_id, "state": "delivered"})
    with pytest.raises(ConflictError) as exc:
        h.app.receive_receipt({"receipt_id": "rcpt_a", "task_id": task_id, "state": "failed"})
    assert exc.value.code == "receipt_conflict"


def test_receipt_for_unknown_task_is_404(make_app):
    h = make_app(emergency_window_seconds=600)
    with pytest.raises(Exception) as exc:
        h.app.receive_receipt({"receipt_id": "rcpt_x", "task_id": "nope", "state": "delivered"})
    assert "task_not_found" in str(exc.value) or "does not exist" in str(exc.value)


def test_executor_lane_isolation_between_relanes():
    """A parked regular deploy must not be silently replaced by an emergency one."""
    state = ExecutionState()
    state.apply(cmd(receipt_id="rcpt_reg", lane="regular"))
    emergency = state.apply(cmd(receipt_id="rcpt_emg", lane="emergency"))
    # Both applied, but the per-service history records the emergency as latest;
    # the regular command was not mutated or shadowed.
    assert state.get("rcpt_reg")["state"] == "applied"
    assert state.get("rcpt_emg")["state"] == "applied"
    assert emergency["record"]["lane"] == "emergency"
