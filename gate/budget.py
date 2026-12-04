"""Rolling-window error-budget arithmetic and release decisions.

The evaluator is a pure function of
``(samples visible at now, config, lane, now, gap_policy)`` so it can be replayed
exactly in tests and in the policy simulation.

Two things make this harder than a fixed-window sum:

* **Buckets are the unit of coverage.**  A bucket ``[b, b+bucket)`` is expected
  once ``now >= b+bucket``.  Missing expected buckets are either still inside
  their late-arrival grace (*settling*) or *final holes*.
* **Only data visible at ``now`` counts.**  Decision inputs can be filtered by
  event receipt time, which is what makes an as-of replay deterministic.

Coverage is honest: ``coverage = covered / expected``.  A policy never edits the
sample set to change the arithmetic — it only chooses whether missing data
blocks the decision.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any, Optional

from .config import ServiceConfig
from .model import BudgetStatus, GapPolicy, Lane, ReleaseStatus


@dataclass
class WindowStats:
    window_seconds: int
    window_start: int
    window_end: int
    bucket_seconds: int
    expected_buckets: int
    covered_buckets: int
    settling_buckets: int
    holes: list[int]
    total_events: int
    bad_events: int
    data_age_seconds: Optional[int]

    @property
    def coverage(self) -> float:
        if self.expected_buckets <= 0:
            return 0.0
        return self.covered_buckets / self.expected_buckets

    @property
    def gap_count(self) -> int:
        return len(self.holes)

    def lowest_hole_start(self) -> Optional[int]:
        return min(self.holes) if self.holes else None

    def highest_settling_start(self) -> Optional[int]:
        starts = [
            b for b in getattr(self, "_all_missing", []) if b not in self.holes
        ] if hasattr(self, "_all_missing") else []
        return max(starts) if starts else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_seconds": self.window_seconds,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "bucket_seconds": self.bucket_seconds,
            "expected_buckets": self.expected_buckets,
            "covered_buckets": self.covered_buckets,
            "settling_buckets": self.settling_buckets,
            "holes": list(self.holes),
            "total_events": self.total_events,
            "bad_events": self.bad_events,
            "coverage": round(self.coverage, 6),
            "data_age_seconds": self.data_age_seconds,
        }


@dataclass
class Budget:
    lane: str
    target: float
    allowed_bad: float
    remaining_bad: float
    remaining_ratio: Optional[float]
    status: str
    reason: str
    window: dict[str, Any]
    policy: str
    fingerprint: str
    min_events_met: bool
    visible_bad_rate: float
    _stats: WindowStats = field(repr=False, default=None)  # type: ignore[assignment]

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane": self.lane,
            "target": self.target,
            "allowed_bad": self.allowed_bad,
            "remaining_bad": self.remaining_bad,
            "remaining_ratio": self.remaining_ratio,
            "status": self.status,
            "reason": self.reason,
            "policy": self.policy,
            "min_events_met": self.min_events_met,
            "visible_bad_rate": round(self.visible_bad_rate, 6),
            **self.window,
            "fingerprint": self.fingerprint,
        }


def _aligned_buckets(start: int, end: int, bucket: int) -> list[int]:
    """Bucket starts fully inside ``[start, end)``."""
    first = -(-start // bucket) * bucket
    out: list[int] = []
    b = first
    while b + bucket <= end:
        out.append(b)
        b += bucket
    return out


def compute_window(
    cfg: ServiceConfig,
    samples: dict[tuple[int, str], dict[str, Any]],
    *,
    now: int,
    lane: str,
    window_end: Optional[int] = None,
) -> tuple[WindowStats, list[int]]:
    """Return stats plus the list of missing expected bucket starts.

    ``window_end`` anchors which buckets the window covers (default: ``now``).
    ``now`` is the clock used to age missing buckets into *settling* vs *hole*.
    On a WAIT retry the window stays anchored where the decision first started,
    so the gate is not chasing newly-completed buckets forever.
    """
    anchor = now if window_end is None else window_end
    if anchor > now:
        raise ValueError("window_end cannot be in the future")
    bucket = max(1, cfg.bucket_seconds)
    window_seconds = cfg.window(lane)
    start = anchor - window_seconds
    expected = _aligned_buckets(start, anchor, bucket)

    total = 0
    bad = 0
    holes: list[int] = []
    missing: list[int] = []
    settling = 0
    covered = 0
    latest_received: Optional[int] = None
    for b in expected:
        total_row = samples.get((b, "total"))
        bad_row = samples.get((b, "bad"))
        if total_row is not None and bad_row is not None:
            covered += 1
            total += int(total_row["value"])
            bad += int(bad_row["value"])
            for row in (total_row, bad_row):
                received = int(row["received_at"])
                if latest_received is None or received > latest_received:
                    latest_received = received
            continue
        missing.append(b)
        age = now - (b + bucket)
        if age < cfg.settle_seconds:
            settling += 1
        else:
            holes.append(b)

    stats = WindowStats(
        window_seconds=window_seconds,
        window_start=start,
        window_end=anchor,
        bucket_seconds=bucket,
        expected_buckets=len(expected),
        covered_buckets=covered,
        settling_buckets=settling,
        holes=holes,
        total_events=total,
        bad_events=bad,
        data_age_seconds=None if latest_received is None else max(0, now - latest_received),
    )
    return stats, missing


def fingerprint(samples: dict[tuple[int, str], dict[str, Any]], *, lane: str, policy: str) -> str:
    """Stable digest of the data a decision was based on."""
    parts = []
    for (bucket_start, kind) in sorted(samples):
        row = samples[(bucket_start, kind)]
        parts.append(f"{bucket_start}:{kind}:{row['revision']}:{row['value']}")
    digest = hashlib.sha256(("|".join(parts) + f"#{lane}#{policy}").encode()).hexdigest()
    return digest[:32]


def _remaining_ratio(stats: WindowStats, target: float) -> tuple[float, Optional[float]]:
    allowed_bad = (1.0 - target) * stats.total_events
    if allowed_bad <= 0:
        return allowed_bad, (0.0 if stats.bad_events > 0 else 1.0)
    return allowed_bad, (allowed_bad - stats.bad_events) / allowed_bad


def evaluate_budget(
    cfg: ServiceConfig,
    samples: dict[tuple[int, str], dict[str, Any]],
    *,
    now: int,
    lane: str,
    gap_policy: Optional[str] = None,
    window_end: Optional[int] = None,
) -> Budget:
    policy = (gap_policy or cfg.gap_policy).lower()
    if policy not in (GapPolicy.OPTIMISTIC.value, GapPolicy.FREEZE.value, GapPolicy.WAIT.value):
        policy = GapPolicy.FREEZE.value
    stats, _missing = compute_window(cfg, samples, now=now, lane=lane, window_end=window_end)
    target = cfg.target_for(lane)
    allowed_bad, remaining_ratio = _remaining_ratio(stats, target)
    min_events_met = stats.total_events >= cfg.min_events
    bad_rate = (stats.bad_events / stats.total_events) if stats.total_events else 0.0

    missing_total = stats.settling_buckets + len(stats.holes)
    if not min_events_met:
        status = BudgetStatus.UNKNOWN.value
        reason = f"insufficient_events:{stats.total_events}<{cfg.min_events}"
    elif policy == GapPolicy.FREEZE.value and missing_total and lane != Lane.EMERGENCY.value:
        # Conservative freeze: any missing expected bucket (late or lost) means
        # the budget cannot be certified, so regular releases are blocked even
        # when the visible data looks fine.  No grace is given.
        status = BudgetStatus.UNKNOWN.value
        reason = f"data_holes:{missing_total}"
    elif remaining_ratio is not None and remaining_ratio <= cfg.freeze_at + 1e-9:
        status = BudgetStatus.EXHAUSTED.value
        reason = f"budget_exhausted:{remaining_ratio:.4f}"
    elif remaining_ratio is not None and remaining_ratio <= cfg.warning_at + 1e-9:
        status = BudgetStatus.WARNING.value
        reason = f"budget_low:{remaining_ratio:.4f}"
    else:
        status = BudgetStatus.HEALTHY.value
        reason = f"budget_healthy:{remaining_ratio:.4f}" if remaining_ratio is not None else "budget_healthy"

    ratio_out = None if remaining_ratio is None else round(remaining_ratio, 6)
    return Budget(
        lane=lane,
        target=target,
        allowed_bad=round(allowed_bad, 6),
        remaining_bad=round(allowed_bad - stats.bad_events, 6),
        remaining_ratio=ratio_out,
        status=status,
        reason=reason,
        window=stats.to_dict(),
        policy=policy,
        fingerprint=fingerprint(samples, lane=lane, policy=policy),
        min_events_met=min_events_met,
        visible_bad_rate=bad_rate,
        _stats=stats,
    )


@dataclass
class Decision:
    lane: str
    status: str
    reason: str
    policy: str
    budget: Budget
    retry_at: Optional[int] = None
    valid_until: int = 0
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane": self.lane,
            "status": self.status,
            "reason": self.reason,
            "policy": self.policy,
            "retry_at": self.retry_at,
            "valid_until": self.valid_until,
            "budget": self.budget.to_dict(),
            **self.detail,
        }


def _hold_until(cfg: ServiceConfig, stats: WindowStats, missing: list[int], now: int) -> int:
    """Earliest time at which every currently-missing bucket has settled.

    Capped by the hard freeze horizon so a persistent hole forces a final
    decision instead of holding the release forever.
    """
    if not missing:
        return now
    settle_deadline = max(b + stats.bucket_seconds + cfg.settle_seconds for b in missing)
    hard_deadline = stats.window_end + cfg.freeze_seconds
    return max(now, min(settle_deadline, hard_deadline))


def decide(
    cfg: ServiceConfig,
    samples: dict[tuple[int, str], dict[str, Any]],
    *,
    now: int,
    lane: str,
    gap_policy: Optional[str] = None,
    window_end: Optional[int] = None,
) -> Decision:
    """Map a budget reading onto ALLOWED / DENIED / PENDING for one lane."""
    budget = evaluate_budget(
        cfg, samples, now=now, lane=lane, gap_policy=gap_policy, window_end=window_end
    )
    policy = budget.policy
    stats = budget._stats
    _, missing = compute_window(cfg, samples, now=now, lane=lane, window_end=window_end)
    valid_until = now + cfg.settle_seconds

    if lane == Lane.EMERGENCY.value:
        return _decide_emergency(budget, stats, policy, cfg, valid_until, now)

    # Regular lane.
    if budget.status == BudgetStatus.EXHAUSTED.value:
        return Decision(
            lane=lane,
            status=ReleaseStatus.DENIED.value,
            reason=budget.reason,
            policy=policy,
            budget=budget,
            valid_until=valid_until,
        )

    if policy == GapPolicy.WAIT.value:
        # Wait while any missing bucket is still inside its grace window.
        if stats.settling_buckets > 0:
            return Decision(
                lane=lane,
                status=ReleaseStatus.PENDING.value,
                reason=f"awaiting_data:{stats.settling_buckets}_settling",
                policy=policy,
                budget=budget,
                retry_at=_hold_until(cfg, stats, missing, now),
                valid_until=valid_until,
            )
        # Nothing is recoverable any more; fall back to the freeze judgement.
        if stats.holes:
            return Decision(
                lane=lane,
                status=ReleaseStatus.DENIED.value,
                reason=f"wait_fallback_freeze:data_holes:{len(stats.holes)}",
                policy=policy,
                budget=budget,
                valid_until=valid_until,
            )

    if budget.status == BudgetStatus.UNKNOWN.value:
        if policy == GapPolicy.OPTIMISTIC.value:
            # Missing events are assumed good; allowed, but the blind spot is
            # recorded in the reason and the coverage field.
            return Decision(
                lane=lane,
                status=ReleaseStatus.ALLOWED.value,
                reason="optimistic_insufficient_data",
                policy=policy,
                budget=budget,
                valid_until=valid_until,
            )
        return Decision(
            lane=lane,
            status=ReleaseStatus.DENIED.value,
            reason=budget.reason,
            policy=policy,
            budget=budget,
            valid_until=valid_until,
        )

    if budget.status == BudgetStatus.HEALTHY.value:
        return Decision(
            lane=lane,
            status=ReleaseStatus.ALLOWED.value,
            reason=budget.reason,
            policy=policy,
            budget=budget,
            valid_until=valid_until,
        )

    if budget.status == BudgetStatus.WARNING.value:
        # Low but not exhausted: release is allowed, but the warning is carried
        # so callers can attach a canary requirement if they want one.
        return Decision(
            lane=lane,
            status=ReleaseStatus.ALLOWED.value,
            reason=budget.reason,
            policy=policy,
            budget=budget,
            valid_until=valid_until,
        )

    return Decision(
        lane=lane,
        status=ReleaseStatus.DENIED.value,
        reason=budget.reason,
        policy=policy,
        budget=budget,
        valid_until=valid_until,
    )


def _decide_emergency(
    budget: Budget,
    stats: WindowStats,
    policy: str,
    cfg: ServiceConfig,
    valid_until: int,
    now: int,
) -> Decision:
    """Zero-error emergency policy over its (usually short) window.

    The emergency lane deliberately does not consult the regular lane's freeze
    state: an incident is exactly when the regular lane is most likely frozen.
    It does require full coverage, because deploying on blind data during an
    incident is the worst possible time to guess.
    """
    lane = Lane.EMERGENCY.value
    missing_total = stats.settling_buckets + len(stats.holes)
    if missing_total:
        # Emergency demands full coverage: during an incident is the worst
        # possible time to certify a deploy on blind data.
        return Decision(
            lane=lane,
            status=ReleaseStatus.DENIED.value,
            reason=f"emergency_data_incomplete:{missing_total}",
            policy=policy,
            budget=budget,
            valid_until=valid_until,
        )
    if not budget.min_events_met:
        return Decision(
            lane=lane,
            status=ReleaseStatus.DENIED.value,
            reason=f"emergency_insufficient_events:{stats.total_events}",
            policy=policy,
            budget=budget,
        )
    if stats.bad_events > 0:
        return Decision(
            lane=lane,
            status=ReleaseStatus.DENIED.value,
            reason=f"emergency_errors:{stats.bad_events}",
            policy=policy,
            budget=budget,
            valid_until=valid_until,
        )
    return Decision(
        lane=lane,
        status=ReleaseStatus.ALLOWED.value,
        reason="emergency_clean_window",
        policy=policy,
        budget=budget,
        valid_until=valid_until,
    )
