"""Offline policy comparison: wait for data vs. conservative freeze.

The simulator replays one ground-truth monitoring timeline through three gap
policies and scores each decision against truth:

* **false blocks** — ground truth says "safe", but the policy denied or held it;
* **incident exposure** — ground truth says "unsafe", but the policy allowed it.

Arrival model (times are offsets from the decision moment ``t=0``).  Each
completed bucket either arrives on time (visible at ``t=0``), arrives *late*
(visible at some offset ``0 < a < settle_seconds``), or is a *permanent hole*
that never arrives.  Late buckets are recoverable by waiting; holes are not.

The three policies use the same budget arithmetic but different views:

* ``optimistic`` — decide at ``t=0`` on visible data and ignore missing buckets.
  Cheap, but a hole can hide an incident.
* ``freeze``      — decide at ``t=0`` and treat every missing completed bucket
  as a hole immediately (no grace).  No exposure from hidden data, but a burst
  of merely-late reports blocks safe releases.
* ``wait``        — hold while buckets are still inside the grace window, then
  re-decide at the settle horizon.  Late data is recovered; permanent holes
  still block.  The price is latency.

For a shocked service the missing buckets are correlated with the incident:
holes preferentially fall on the spiking buckets, which is precisely how a
blind "decide on what we can see" policy ends up allowing a bad rollout.
"""

from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass
from typing import Any, Iterable, Optional

from .budget import decide
from .config import ServiceConfig


@dataclass
class Truth:
    safe: bool
    spike: bool


@dataclass
class Bucket:
    start: int
    total: int
    bad: int
    arrival: Optional[int]   # offset from t=0 at which it becomes visible; None = permanent hole


def generate_truth(seed: int) -> dict[str, Truth]:
    rng = random.Random(seed)
    out = {}
    for name in ("checkout", "search", "ledger"):
        shocked = rng.random() < 0.3
        out[name] = Truth(safe=not shocked, spike=shocked)
    return out


def generate_buckets(
    truth: dict[str, Truth],
    *,
    window: int,
    bucket: int,
    delay_ratio: float,
    hole_ratio: float,
    settle: int,
    seed: int,
) -> dict[str, list[Bucket]]:
    rng = random.Random(seed)
    out: dict[str, list[Bucket]] = {}
    for service, t in truth.items():
        starts = list(range(-window, 0, bucket))
        # Incident spikes live in the second half of the window.
        spike_idx: set[int] = set()
        if t.spike:
            spike_idx = set(
                rng.sample(range(len(starts) // 2, len(starts)), k=max(1, len(starts) // 4))
            )
        buckets = []
        for idx, start in enumerate(starts):
            total = rng.randint(800, 1200)
            # Every bucket is visible at decision time unless it is late or a
            # hole; the exact delivery offset only matters for late buckets.
            is_hole = rng.random() < hole_ratio
            is_late = (not is_hole) and rng.random() < delay_ratio

            # The incident is itself the reason data goes missing: an outage
            # degrades the metrics pipeline along with the service, so affected
            # buckets disproportionately become holes.  This is why blind
            # optimism is dangerous precisely during an incident.
            if idx in spike_idx and rng.random() < 0.6:
                is_hole, is_late = True, False

            if is_hole:
                bad = 0  # never observed; truth still says the service was hurt
                arrival = None
            else:
                bad = _bucket_bad(rng, total, idx in spike_idx)
                arrival = rng.randint(1, max(1, settle - 1)) if is_late else min(
                    -(start + bucket), 0
                )
            buckets.append(Bucket(start, total, bad, arrival))
        out[service] = buckets
    return out


SAFE_BAD_RATE = 0.0002
SPIKE_BAD_RATE = 0.20


def _bucket_bad(rng: random.Random, total: int, spiking: bool) -> int:
    rate = SPIKE_BAD_RATE if spiking else SAFE_BAD_RATE
    be = total * rate
    return max(0, int(rng.gauss(be, max(1.0, be ** 0.5))))


def visible_at(buckets: list[Bucket], now: int) -> dict[tuple[int, str], dict[str, Any]]:
    samples: dict[tuple[int, str], dict[str, Any]] = {}
    for b in buckets:
        if b.arrival is None or b.arrival > now:
            continue
        samples[(b.start, "total")] = {"value": b.total, "revision": 1, "received_at": max(0, b.arrival)}
        samples[(b.start, "bad")] = {"value": b.bad, "revision": 1, "received_at": max(0, b.arrival)}
    return samples


def base_config(*, window: int, bucket: int, settle: int, no_grace: bool) -> ServiceConfig:
    return ServiceConfig(
        name="sim",
        window_seconds=window,
        bucket_seconds=bucket,
        target=0.999,
        warning_at=0.25,
        freeze_at=0.0,
        min_events=100,
        settle_seconds=0 if no_grace else settle,
        freeze_seconds=settle * 2,
        gap_policy="freeze",
    )


def decide_for(
    buckets: list[Bucket],
    truth: dict[str, Truth],
    cfg: ServiceConfig,
    *,
    policy: str,
    settle: int,
) -> dict[str, dict[str, Any]]:
    """Return per-service final decision for one policy."""
    results: dict[str, dict[str, Any]] = {}
    for service, t in truth.items():
        first = decide(cfg, visible_at(buckets[service], 0), now=0, lane="regular", gap_policy=policy)
        pending = first.status == "pending"
        if policy == "wait" and pending:
            retry_at = first.retry_at or settle
            # Resume against the ORIGINAL window anchor (t=0), so waiting does
            # not chase newly-completed buckets forever.
            final = decide(
                cfg, visible_at(buckets[service], retry_at), now=retry_at,
                lane="regular", gap_policy="wait", window_end=0,
            )
        else:
            final = first
        results[service] = {
            "truth_safe": t.safe,
            "immediate_status": first.status,
            "immediate_reason": first.reason,
            "final_status": final.status,
            "final_reason": final.reason,
            "retry_at": first.retry_at if pending else None,
            "blocked": final.status in ("denied", "pending"),
            "allowed": final.status == "allowed",
        }
    return results


def run_scenario(
    *,
    seed: int = 1,
    window: int = 3600,
    bucket: int = 300,
    delay_ratio: float = 0.10,
    hole_ratio: float = 0.02,
    settle: int = 900,
) -> dict[str, Any]:
    truth = generate_truth(seed)
    buckets = generate_buckets(
        truth, window=window, bucket=bucket, delay_ratio=delay_ratio,
        hole_ratio=hole_ratio, settle=settle, seed=seed + 7,
    )
    # Freeze has no grace: every missing completed bucket is a hole at t=0.
    # Wait uses the grace window; optimistic ignores missing buckets altogether.
    configs = {
        "optimistic": base_config(window=window, bucket=bucket, settle=settle, no_grace=False),
        "freeze": base_config(window=window, bucket=bucket, settle=settle, no_grace=True),
        "wait": base_config(window=window, bucket=bucket, settle=settle, no_grace=False),
    }
    out: dict[str, Any] = {
        "parameters": {
            "seed": seed, "window_seconds": window, "bucket_seconds": bucket,
            "delay_ratio": delay_ratio, "hole_ratio": hole_ratio, "settle_seconds": settle,
        },
        "policies": {},
    }
    for policy in ("optimistic", "freeze", "wait"):
        decisions = decide_for(buckets, truth, configs[policy], policy=policy, settle=settle)
        fb = sum(1 for d in decisions.values() if d["blocked"] and d["truth_safe"])
        ex = sum(1 for d in decisions.values() if d["allowed"] and not d["truth_safe"])
        out["policies"][policy] = {
            "false_blocks": fb,
            "exposure": ex,
            "decisions": decisions,
        }
    return out


def aggregate(scenarios: list[dict[str, Any]]) -> dict[str, Any]:
    totals = {p: {"false_blocks": 0, "exposure": 0} for p in ("optimistic", "freeze", "wait")}
    for sc in scenarios:
        for policy, data in sc["policies"].items():
            totals[policy]["false_blocks"] += data["false_blocks"]
            totals[policy]["exposure"] += data["exposure"]
    return totals


def sweep(
    *,
    seeds: Iterable[int] = range(1, 9),
    severities: Iterable[tuple[float, float]] = ((0.02, 0.00), (0.10, 0.01), (0.20, 0.05), (0.35, 0.10)),
) -> list[dict[str, Any]]:
    rows = []
    for delay_ratio, hole_ratio in severities:
        scenarios = [run_scenario(seed=s, delay_ratio=delay_ratio, hole_ratio=hole_ratio) for s in seeds]
        totals = aggregate(scenarios)
        rows.append({
            "delay_ratio": delay_ratio,
            "hole_ratio": hole_ratio,
            "seeds": len(scenarios),
            "totals": totals,
        })
    return rows


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Compare gap policies against ground truth")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--delay-ratio", type=float, default=0.10)
    parser.add_argument("--hole-ratio", type=float, default=0.02)
    parser.add_argument("--sweep", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    if args.sweep:
        out = {"sweep": sweep()}
    else:
        out = run_scenario(seed=args.seed, delay_ratio=args.delay_ratio, hole_ratio=args.hole_ratio)
    if args.json:
        print(json.dumps(out, indent=2, sort_keys=True))
        return 0
    if "sweep" in out:
        print(f"{'delay':>6} {'holes':>6} | {'optimistic fb/ex':>18} | {'freeze fb/ex':>14} | {'wait fb/ex':>12}")
        for row in out["sweep"]:
            t = row["totals"]
            print(
                f"{row['delay_ratio']:>6.2f} {row['hole_ratio']:>6.2f} | "
                f"{t['optimistic']['false_blocks']:>8}/{t['optimistic']['exposure']:<8} | "
                f"{t['freeze']['false_blocks']:>6}/{t['freeze']['exposure']:<6} | "
                f"{t['wait']['false_blocks']:>5}/{t['wait']['exposure']:<5}"
            )
        return 0
    for policy, data in out["policies"].items():
        print(f"{policy:>10}: false_blocks={data['false_blocks']} exposure={data['exposure']}")
        for name, d in data["decisions"].items():
            print(f"   {name:>8} safe={d['truth_safe']!s:>5} final={d['final_status']:>8} ({d['final_reason']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
