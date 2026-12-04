"""Policy comparison: waiting vs. conservative freeze vs. blind optimism."""

from __future__ import annotations

from gate.simulate import aggregate, run_scenario, sweep
from gate.budget import decide
from gate.config import ServiceConfig


def test_optimistic_trades_false_blocks_for_exposure():
    """Blind optimism allows bad releases that holes would have exposed."""
    scenarios = [run_scenario(seed=s, delay_ratio=0.1, hole_ratio=0.05) for s in range(1, 9)]
    totals = aggregate(scenarios)
    assert totals["optimistic"]["exposure"] > 0
    assert totals["freeze"]["exposure"] == 0


def test_freeze_has_no_exposure_but_blocks_safe_releases():
    scenarios = [run_scenario(seed=s, delay_ratio=0.1, hole_ratio=0.05) for s in range(1, 9)]
    totals = aggregate(scenarios)
    assert totals["freeze"]["exposure"] == 0
    assert totals["freeze"]["false_blocks"] > 0


def test_wait_reduces_false_blocks_relative_to_freeze_when_data_is_late():
    """With late (recoverable) data and no permanent holes, waiting recovers
    the decisions freezing gets wrong."""
    scenarios = [run_scenario(seed=s, delay_ratio=0.25, hole_ratio=0.0) for s in range(1, 13)]
    totals = aggregate(scenarios)
    assert totals["wait"]["false_blocks"] < totals["freeze"]["false_blocks"]
    assert totals["wait"]["exposure"] == 0


def test_wait_still_blocks_permanent_holes():
    """Waiting cannot invent data: permanent holes still deny."""
    # Aggregate over seeds: whenever a permanent hole reaches the decision,
    # wait denies rather than pretending the missing data was clean.
    all_wait = {}
    for seed in range(1, 13):
        h = run_scenario(seed=seed, delay_ratio=0.0, hole_ratio=0.06)
        all_wait.update(h["policies"]["wait"]["decisions"])
    hole_denials = [
        d for d in all_wait.values() if "data_holes" in d["final_reason"]
    ]
    assert hole_denials
    for d in hole_denials:
        assert d["final_status"] == "denied"


def test_sweep_shows_monotone_tradeoff():
    rows = sweep(seeds=range(1, 6))
    # As data loss worsens, freeze and wait false blocks grow; optimism's exposure
    # does not disappear.
    freeze_fb = [r["totals"]["freeze"]["false_blocks"] for r in rows]
    assert freeze_fb == sorted(freeze_fb)
    total_optimistic_exposure = sum(r["totals"]["optimistic"]["exposure"] for r in rows)
    assert total_optimistic_exposure > 0


def test_wait_latency_is_bounded_by_freeze_horizon():
    """A persistent hole must not hold a release forever."""
    cfg = ServiceConfig(
        name="s", window_seconds=3600, bucket_seconds=300, target=0.999,
        warning_at=0.25, freeze_at=0.0, min_events=100, settle_seconds=900,
        freeze_seconds=600, gap_policy="wait",
    )
    now = 3600
    samples = {}
    for b in range(0, now - 300, 300):  # newest completed bucket missing
        samples[(b, "total")] = {"value": 1000, "revision": 1, "received_at": b}
        samples[(b, "bad")] = {"value": 0, "revision": 1, "received_at": b}
    decision = decide(cfg, samples, now=now, lane="regular", gap_policy="wait")
    assert decision.status == "pending"
    assert decision.retry_at <= now + cfg.freeze_seconds
