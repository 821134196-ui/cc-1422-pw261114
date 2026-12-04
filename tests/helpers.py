"""Shared test fixtures: a controllable clock and in-memory gate."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gate.config import ServiceConfig
from gate.executor_client import ExecutorClient, ExecutorConfig
from gate.server import GateApp, GateConfig
from gate.store import Store

BASE = 100_200  # divisible by every bucket size used in tests


def make_cfg(**overrides) -> ServiceConfig:
    defaults = dict(
        name="checkout",
        window_seconds=3600,
        bucket_seconds=300,
        target=0.999,
        warning_at=0.25,
        freeze_at=0.0,
        min_events=100,
        settle_seconds=900,
        freeze_seconds=1800,
        gap_policy="freeze",
    )
    defaults.update(overrides)
    return ServiceConfig(**defaults)


def aligned_starts(window: int, bucket: int, now: int) -> list[int]:
    start = -(-(now - window) // bucket) * bucket
    out = []
    b = start
    while b + bucket <= now:
        out.append(b)
        b += bucket
    return out


class Harness:
    def __init__(self, *, transport=None, token: str = "", auto_dispatch: bool = False, **cfg_overrides):
        if transport is None:
            # Default: a healthy executor, never real network I/O.
            transport = lambda url, payload, timeout: (200, {"outcome": "applied"})
        self.now = BASE
        self.store = Store(":memory:")
        self.cfg = make_cfg(**cfg_overrides)
        self.config = GateConfig(
            services={"checkout": self.cfg},
            executor=ExecutorConfig(base_url="http://executor.test", max_attempts=3, backoff_seconds=0),
            api_token=token,
            default_gap_policy=self.cfg.gap_policy,
        )
        self.attempts: list[dict] = []
        self.client = ExecutorClient(
            self.config.executor,
            transport=transport,
            sleeper=lambda _s: None,
            on_attempt=self.attempts.append,
        )
        self.app = GateApp(
            self.store, self.config, clock=lambda: self.now,
            executor_client=self.client, auto_dispatch=auto_dispatch,
        )

    @property
    def starts(self) -> list[int]:
        return aligned_starts(self.cfg.window_seconds, self.cfg.bucket_seconds, self.now)

    def fill(self, *, total: int = 1000, bad: int = 0, starts=None, source: str = "monitor") -> None:
        for b in (starts if starts is not None else self.starts):
            self.app.ingest({"service": "checkout", "bucket_start": b, "kind": "total",
                             "value": total, "source": source})
            self.app.ingest({"service": "checkout", "bucket_start": b, "kind": "bad",
                             "value": bad, "source": source})

    def release(self, *, lane: str = "regular", version: str = "v1", incident_id=None, actor: str = "ci"):
        payload = {"service": "checkout", "version": version, "lane": lane, "actor": actor}
        if incident_id is not None:
            payload["incident_id"] = incident_id
        return self.app.create_release(payload)
