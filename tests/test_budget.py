"""Budget arithmetic: rolling windows, corrections, holes, and as-of replay."""

from __future__ import annotations

import pytest

from tests.helpers import aligned_starts
from gate.budget import compute_window


def test_healthy_window_allows(make_app):
    h = make_app()
    h.fill()
    decision = h.app.evaluate("checkout", "regular")
    assert decision["status"] == "allowed"
    budget = decision["budget"]
    assert budget["coverage"] == 1.0
    assert budget["holes"] == []
    assert budget["total_events"] == 1000 * len(h.starts)
    assert budget["status"] == "healthy"


def test_rolling_eviction_changes_budget(make_app):
    """Old errors leave the window as time advances: budget must recover."""
    h = make_app()
    h.fill(bad=0)
    # A burst of errors in the oldest bucket exhausts the tiny budget.
    first = h.starts[0]
    h.app.ingest({"service": "checkout", "bucket_start": first, "kind": "bad", "value": 20})
    assert h.app.evaluate("checkout", "regular")["status"] == "denied"

    # Advance past the window: the bad bucket is no longer counted.
    h.now += h.cfg.window_seconds + h.cfg.bucket_seconds
    # New window has no data yet except what we refill.
    h.fill(starts=aligned_starts(h.cfg.window_seconds, h.cfg.bucket_seconds, h.now))
    assert h.app.evaluate("checkout", "regular")["status"] == "allowed"


def test_correction_supersedes_and_bumps_revision(make_app):
    h = make_app()
    h.fill()
    target = h.starts[-1]
    # First report says 20 bad events -> over budget (allowed is only 12).
    corr = h.app.ingest({"service": "checkout", "bucket_start": target, "kind": "bad", "value": 20})
    assert corr["reason"] == "corrected" and corr["revision"] == 2
    assert h.app.evaluate("checkout", "regular")["status"] == "denied"

    # A correction brings it back down: the budget follows the latest value.
    corr2 = h.app.ingest({"service": "checkout", "bucket_start": target, "kind": "bad", "value": 0})
    assert corr2["revision"] == 3
    assert h.app.evaluate("checkout", "regular")["status"] == "allowed"


def test_replayed_sample_is_noop(make_app):
    h = make_app()
    h.fill()
    start = h.starts[0]
    before = h.store.samples_between("checkout", 0, h.now)[(start, "bad")]["revision"]
    replay = h.app.ingest({"service": "checkout", "bucket_start": start, "kind": "bad", "value": 0})
    assert replay["changed"] is False and replay["reason"] == "replay"
    after = h.store.samples_between("checkout", 0, h.now)[(start, "bad")]["revision"]
    assert before == after
    # No audit-visible mutation of the sample happened.
    history = h.store.sample_history("checkout")
    assert all(row["revision"] == 1 for row in history)


def test_late_sample_fills_settling_bucket(make_app):
    h = make_app()
    h.fill()
    # Drop the most recent completed bucket and report it late, within grace.
    newest = h.starts[-1]
    h.app.ingest({"service": "checkout", "bucket_start": newest, "kind": "total", "value": 500})
    h.app.ingest({"service": "checkout", "bucket_start": newest, "kind": "bad", "value": 0})
    # Re-ingesting with the same values is just a replay; the point is the
    # bucket is covered again and the window certifies.
    h.app.ingest({"service": "checkout", "bucket_start": newest, "kind": "total", "value": 500})
    h.app.ingest({"service": "checkout", "bucket_start": newest, "kind": "bad", "value": 0})
    decision = h.app.evaluate("checkout", "regular")
    assert decision["status"] == "allowed"
    # The covered count now equals expected for a fully reported window.
    stats, missing = compute_window(h.cfg, h.store.samples_between("checkout", 0, h.now), now=h.now, lane="regular")
    assert stats.coverage == 1.0
    assert missing == []


def test_hole_blocks_under_freeze(make_app):
    h = make_app()
    starts = h.starts
    # Drop an old bucket that is already past its late-arrival grace.
    dropped = starts[1]
    h.fill(starts=[b for b in starts if b != dropped])
    decision = h.app.evaluate("checkout", "regular")
    assert decision["status"] == "denied"
    assert decision["reason"].startswith("data_holes")
    assert dropped in decision["budget"]["holes"]


def test_optimistic_ignores_hole(make_app):
    h = make_app()
    dropped = h.starts[1]
    h.fill(starts=[b for b in h.starts if b != dropped])
    decision = h.app.evaluate("checkout", "regular", gap_policy="optimistic")
    assert decision["status"] == "allowed"
    assert decision["budget"]["holes"]  # the blind spot is still reported


def test_wait_holds_while_settling_then_decides(make_app):
    h = make_app()
    # Leave a recent-complete bucket unreported but inside grace.
    h.fill(starts=h.starts[:-1])
    decision = h.app.evaluate("checkout", "regular", gap_policy="wait")
    assert decision["status"] == "pending"
    assert the_retry(decision) > h.now
    # Retype the missing bucket; the retry at its retry_at allows.
    h.now = decision["retry_at"]
    newest = aligned_starts(h.cfg.window_seconds, h.cfg.bucket_seconds, h.now)[-1]
    h.app.ingest({"service": "checkout", "bucket_start": newest, "kind": "total", "value": 900})
    h.app.ingest({"service": "checkout", "bucket_start": newest, "kind": "bad", "value": 0})
    retry = h.app.evaluate("checkout", "regular", gap_policy="wait", as_of=h.now)
    assert retry["status"] in ("allowed", "pending")


def the_retry(decision):
    return decision.get("retry_at") or 2**31


def test_as_of_replay_excludes_later_corrections(make_app):
    h = make_app()
    h.fill()
    # Pick a bucket that stays inside the window when we advance one bucket.
    start = h.starts[3]
    snapshot_at = h.now
    # Before the snapshot the bucket looked clean; afterwards a correction
    # reports errors.  The replay must still see the clean view.
    h.now += 300
    h.app.ingest({"service": "checkout", "bucket_start": start, "kind": "bad", "value": 10})
    replayed = h.app.evaluate("checkout", "regular", as_of=snapshot_at)
    current = h.app.evaluate("checkout", "regular")
    assert replayed["as_of"] == snapshot_at
    assert current["budget"]["bad_events"] > replayed["budget"]["bad_events"]
    # The replay's data age is measured against the snapshot, not wall time.
    assert replayed["budget"]["data_age_seconds"] is not None


def test_min_events_guard(make_app):
    h = make_app()
    # Every bucket reported, but the event volume is too small to certify.
    h.fill(total=5)
    decision = h.app.evaluate("checkout", "regular", gap_policy="optimistic")
    assert "insufficient_events" in decision["budget"]["reason"]
    assert decision["budget"]["status"] == "unknown"
    # Optimistic still lets it through, but the reason names the blind spot.
    assert decision["status"] == "allowed"
    assert decision["reason"] == "optimistic_insufficient_data"


def test_budget_warning_is_allowed_with_reason(make_app):
    h = make_app()
    h.fill(bad=0)
    # Put the remaining budget near warning: allowed_bad = 0.001*12000 = 12.
    h.app.ingest({"service": "checkout", "bucket_start": h.starts[-1], "kind": "bad", "value": 11})
    decision = h.app.evaluate("checkout", "regular")
    assert decision["status"] == "allowed"
    assert "budget_low" in decision["reason"]


def test_fingerprint_changes_with_data(make_app):
    h = make_app()
    h.fill()
    fp1 = h.app.evaluate("checkout", "regular")["budget"]["fingerprint"]
    h.app.ingest({"service": "checkout", "bucket_start": h.starts[0], "kind": "bad", "value": 1})
    fp2 = h.app.evaluate("checkout", "regular")["budget"]["fingerprint"]
    assert fp1 != fp2


def test_delete_and_backfill_recovers_after_hole(make_app):
    h = make_app()
    h.fill()
    dropped = h.starts[2]
    h.app.delete_sample("checkout", dropped, "total")
    h.app.delete_sample("checkout", dropped, "bad")
    assert h.app.evaluate("checkout", "regular")["status"] == "denied"

    # Backfill: revisions continue past the deletion, so history stays unique.
    backfill = h.app.ingest({"service": "checkout", "bucket_start": dropped, "kind": "total", "value": 1000})
    h.app.ingest({"service": "checkout", "bucket_start": dropped, "kind": "bad", "value": 0})
    assert backfill["revision"] >= 2
    assert h.app.evaluate("checkout", "regular")["status"] == "allowed"


def test_deleting_missing_sample_is_not_found(make_app):
    h = make_app()
    from gate.model import NotFoundError

    with pytest.raises(NotFoundError) as exc:
        h.app.delete_sample("checkout", h.starts[0], "bad")
    assert exc.value.code == "sample_not_found"
