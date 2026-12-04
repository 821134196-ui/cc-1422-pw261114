"""The release-gate service: HTTP API, ledger, lanes and receipts.

Responsibilities
----------------
* ingest monitoring samples (late, replayed and corrected) idempotently;
* evaluate rolling error budgets per service and per lane;
* issue ALLOWED / DENIED / PENDING decisions and ledger them;
* hand ALLOWED regular decisions to the local executor, and never hand it a
  decision that was frozen or superseded (emergency decisions carry their own
  lane and release identity, so they cannot ride a regular task);
* absorb executor receipts (including retries) exactly once;
* answer "what would the budget say now?" for an as-of replay.

The HTTP layer is a thin wrapper over ``GateApp``; tests drive the app directly
with a controllable clock and an injected executor transport.
"""

from __future__ import annotations

import argparse
import os
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional

from .budget import decide
from .config import ServiceConfig, load_services
from .executor_client import ExecutorClient, ExecutorConfig, command_for, receipt_id_for
from .http_util import JsonHTTPRequestHandler, Router, json_response, query_int
from .model import (
    AuthError,
    ConflictError,
    Lane,
    NotFoundError,
    ReleaseStatus,
    ValidationError,
    require_int,
    require_str,
)
from .store import Store


@dataclass
class GateConfig:
    services: dict[str, ServiceConfig]
    executor: ExecutorConfig
    api_token: str = ""
    default_gap_policy: str = "freeze"

    @classmethod
    def from_file(cls, path: Optional[str], *, executor_overrides: Optional[dict[str, Any]] = None) -> "GateConfig":
        raw: dict[str, Any] = {}
        executor_raw: dict[str, Any] = {}
        if path and os.path.exists(path):
            from .config import _load_raw

            loaded = _load_raw(path)
            executor_raw = loaded.pop("executor", {}) if isinstance(loaded, dict) else {}
            raw = loaded
            if "services" not in raw and raw:
                raw = {"services": raw}
        token = os.environ.get("GATE_API_TOKEN", "")
        if isinstance(executor_raw, dict):
            token = str(executor_raw.get("api_token", token))
            executor_raw.pop("api_token", None)
        overrides = dict(executor_overrides or {})
        executor_raw.update({k: v for k, v in overrides.items() if v is not None})
        services = load_services(path) if path and os.path.exists(path) else {}
        return cls(
            services=services,
            executor=ExecutorConfig.from_dict(executor_raw),
            api_token=token,
            default_gap_policy=str(executor_raw.get("default_gap_policy", "freeze")),
        )


class GateApp:
    def __init__(
        self,
        store: Store,
        config: GateConfig,
        *,
        clock: Callable[[], int] = lambda: int(time.time()),
        executor_client: Optional[ExecutorClient] = None,
        auto_dispatch: bool = True,
    ) -> None:
        self.store = store
        self.config = config
        self.clock = clock
        self.executor = executor_client or ExecutorClient(config.executor)
        self.auto_dispatch = auto_dispatch
        self._lock = threading.RLock()

    # -------------------------------------------------------------- helpers
    def service(self, name: str) -> ServiceConfig:
        cfg = self.config.services.get(name)
        if cfg is None:
            raise NotFoundError("unknown_service", f"service {name} is not configured")
        return cfg

    def _authorize(self, token: Optional[str]) -> None:
        if self.config.api_token and token != self.config.api_token:
            raise AuthError("unauthorized", "missing or invalid bearer token")

    def _samples(self, service: str, *, now: int, lane: str) -> dict[tuple[int, str], dict[str, Any]]:
        cfg = self.service(service)
        window = cfg.window(lane) + 2 * cfg.bucket_seconds
        start = now - window
        return self.store.samples_between(service, start, now + cfg.bucket_seconds)

    def _visible_samples(
        self, service: str, *, now: int, lane: str, as_of: int
    ) -> dict[tuple[int, str], dict[str, Any]]:
        """Reconstruct the window as it stood at ``as_of``.

        The current row is used when it was received by ``as_of``; otherwise the
        latest historical revision received by then is used; otherwise the
        bucket was simply not yet visible.  This makes as-of replay independent
        of later corrections rather than merely hiding the current value.
        """
        cfg = self.service(service)
        window = cfg.window(lane) + 2 * cfg.bucket_seconds
        start = now - window
        # Current rows visible as of the snapshot.
        visible: dict[tuple[int, str], dict[str, Any]] = {}
        for key, row in self._samples(service, now=now, lane=lane).items():
            if int(row["received_at"]) <= as_of:
                visible[key] = row
        # Fill any bucket whose current row arrives later from history.
        history = self.store.sample_history_between(service, start, now + cfg.bucket_seconds, as_of)
        for key, row in history.items():
            if key not in visible:
                visible[key] = row
        return visible

    # ----------------------------------------------------------------- REST
    def ingest(self, payload: dict[str, Any], token: Optional[str] = None) -> dict[str, Any]:
        self._authorize(token)
        service = require_str(payload, "service")
        kind = require_str(payload, "kind")
        if kind not in ("total", "bad"):
            raise ValidationError("invalid_kind", "kind must be 'total' or 'bad'", field="kind")
        bucket_start = require_int(payload, "bucket_start", minimum=0)
        value = require_int(payload, "value", minimum=0)
        source = payload.get("source", "monitor")
        if not isinstance(source, str) or len(source) > 100:
            source = "monitor"
        cfg = self.service(service)
        now = self.clock()
        reported_at = payload.get("reported_at")
        received_at = now
        if isinstance(reported_at, int) and not isinstance(reported_at, bool):
            if reported_at > now:
                raise ValidationError("invalid_field", "reported_at is in the future", field="reported_at")
            if now - reported_at > cfg.late_reports_max_age_seconds:
                raise ValidationError(
                    "sample_too_old",
                    "report is older than the configured late-report horizon",
                    age_seconds=now - reported_at,
                )
            received_at = now
        bucket = cfg.bucket_seconds
        if bucket_start % bucket:
            raise ValidationError(
                "misaligned_bucket",
                f"bucket_start must be a multiple of bucket_seconds={bucket}",
                bucket_start=bucket_start,
                bucket_seconds=bucket,
            )
        # Reject samples far outside any window that could matter.
        if bucket_start + bucket > now + cfg.window_seconds:
            raise ValidationError("sample_too_new", "bucket is in the future", bucket_start=bucket_start)
        result = self.store.ingest_sample(
            service, bucket_start, kind, value, source=source, received_at=received_at
        )
        self.store.audit(
            now,
            "monitor",
            "sample.ingested",
            f"{service}:{bucket_start}:{kind}",
            {"value": value, "source": source, **result},
        )
        return {"service": service, "bucket_start": bucket_start, "kind": kind, "value": value, **result, "received_at": received_at}

    def delete_sample(self, service: str, bucket_start: int, kind: str, token: Optional[str] = None) -> dict[str, Any]:
        """Administrative repair: remove a sample so it can be re-reported."""
        self._authorize(token)
        self.service(service)
        if kind not in ("total", "bad"):
            raise ValidationError("invalid_kind", "kind must be total or bad", field="kind")
        removed = self.store.delete_sample(service, bucket_start, kind)
        self.store.audit(self.clock(), "operator", "sample.removed",
                         f"{service}:{bucket_start}:{kind}", {"removed": removed})
        if not removed:
            raise NotFoundError("sample_not_found", "no matching sample")
        return {"service": service, "bucket_start": bucket_start, "kind": kind, "removed": True}

    def evaluate(self, service: str, lane: str, *, gap_policy: Optional[str] = None, as_of: Optional[int] = None) -> dict[str, Any]:
        cfg = self.service(service)
        now = self.clock()
        if as_of is not None and as_of > now:
            raise ValidationError("invalid_field", "as_of is in the future", field="as_of")
        # As-of replay is a view of the past: the window anchor and the
        # settling/hole clock are both the snapshot time, and only samples
        # received by then exist.  This reproduces the historical decision.
        anchor = now if as_of is None else as_of
        samples = (
            self._visible_samples(service, now=anchor, lane=lane, as_of=anchor)
            if as_of is not None
            else self._samples(service, now=now, lane=lane)
        )
        decision = decide(
            cfg, samples, now=anchor, lane=lane,
            gap_policy=gap_policy or self.config.default_gap_policy,
        )
        out = decision.to_dict()
        out["service"] = service
        out["evaluated_at"] = now
        if as_of is not None:
            out["as_of"] = as_of
        return out

    def create_release(self, payload: dict[str, Any], token: Optional[str] = None) -> dict[str, Any]:
        self._authorize(token)
        service = require_str(payload, "service")
        cfg = self.service(service)
        version = require_str(payload, "version", max_len=120)
        lane = str(payload.get("lane", Lane.REGULAR.value)).lower()
        if lane not in (Lane.REGULAR.value, Lane.EMERGENCY.value):
            raise ValidationError("invalid_lane", "lane must be 'regular' or 'emergency'", field="lane")
        incident_id = payload.get("incident_id")
        if lane == Lane.EMERGENCY.value:
            if not isinstance(incident_id, str) or not incident_id.strip():
                raise ValidationError(
                    "incident_required",
                    "emergency releases require an incident_id",
                    field="incident_id",
                )
            incident_id = incident_id.strip()
        elif incident_id is not None and not isinstance(incident_id, str):
            raise ValidationError("invalid_field", "incident_id must be a string", field="incident_id")
        actor = payload.get("actor") or "unknown"
        if not isinstance(actor, str) or len(actor) > 100:
            actor = "unknown"
        now = self.clock()
        release = self.store.create_release(
            service=service,
            version=version,
            lane=lane,
            incident_id=incident_id,
            actor=actor,
            created_at=now,
        )
        return release

    def decide_release(
        self,
        release_id: str,
        payload: dict[str, Any],
        token: Optional[str] = None,
        *,
        dispatch: Optional[bool] = None,
    ) -> dict[str, Any]:
        self._authorize(token)
        release = self.store.get_release(release_id)
        if release["status"] in (ReleaseStatus.ALLOWED.value, ReleaseStatus.DENIED.value) and not payload.get("reevaluate"):
            latest = self.store.latest_decision(release_id)
            if latest is not None:
                return {
                    "release": release,
                    "decision": latest,
                    "reused": True,
                    "dispatch": {"dispatched": False, "reason": "already_decided"},
                }
        gap_policy = payload.get("gap_policy")
        if gap_policy is not None and gap_policy not in ("optimistic", "freeze", "wait"):
            raise ValidationError("invalid_gap_policy", "unknown gap policy", field="gap_policy")
        cfg = self.service(release["service"])
        now = self.clock()
        samples = self._samples(release["service"], now=now, lane=release["lane"])
        decision = decide(cfg, samples, now=now, lane=release["lane"], gap_policy=gap_policy or self.config.default_gap_policy)

        # A pending decision is terminal for this call: the client retries later.
        if decision.status == ReleaseStatus.PENDING.value:
            stored = self.store.add_decision(
                release_id=release_id,
                lane=decision.lane,
                status=decision.status,
                evaluated_at=now,
                valid_until=decision.valid_until,
                retry_at=decision.retry_at,
                policy=decision.policy,
                reason=decision.reason,
                budget=decision.budget.to_dict(),
                fingerprint=decision.budget.fingerprint,
            )
            self.store.audit(now, "gate", "release.pending", release_id, {"decision_id": stored["id"], "reason": decision.reason})
            return {"release": self.store.get_release(release_id), "decision": stored, "reused": False, "dispatch": {"dispatched": False, "reason": "pending"}}

        self.store.supersede_decisions(release_id)
        stored = self.store.add_decision(
            release_id=release_id,
            lane=decision.lane,
            status=decision.status,
            evaluated_at=now,
            valid_until=decision.valid_until,
            retry_at=decision.retry_at,
            policy=decision.policy,
            reason=decision.reason,
            budget=decision.budget.to_dict(),
            fingerprint=decision.budget.fingerprint,
        )
        self.store.audit(
            now,
            "gate",
            "release.decided",
            release_id,
            {"decision_id": stored["id"], "status": stored["status"], "reason": decision.reason, "lane": decision.lane},
        )
        dispatch_result = {"dispatched": False, "reason": "not_allowed"}
        should_dispatch = self.auto_dispatch if dispatch is None else dispatch
        if stored["status"] == ReleaseStatus.ALLOWED.value and should_dispatch:
            dispatch_result = self._dispatch(self.store.get_release(release_id), stored)
        return {
            "release": self.store.get_release(release_id),
            "decision": stored,
            "reused": False,
            "dispatch": dispatch_result,
        }

    def _dispatch(self, release: dict[str, Any], decision: dict[str, Any]) -> dict[str, Any]:
        """Hand an allowed decision to the local executor as an idempotent task."""
        command = command_for(decision, release)
        command["receipt_id"] = receipt_id_for(command)
        task = self.store.create_task(
            release_id=release["id"],
            decision_id=decision["id"],
            service=release["service"],
            version=release["version"],
            lane=release["lane"],
            created_at=self.clock(),
            detail={"command": command},
        )
        submitted = self.executor.submit(command)
        now = self.clock()
        if submitted["ok"]:
            self.store.set_task_state(task["id"], "delivered", now, {"executor": submitted.get("receipt")})
        else:
            state = "failed" if submitted.get("permanent") else "queued"
            self.store.set_task_state(
                task["id"],
                state,
                now,
                {"error": submitted.get("error"), "attempts": submitted.get("attempts")},
            )
        return {
            "dispatched": True,
            "task_id": task["id"],
            "receipt_id": command["receipt_id"],
            "ok": submitted["ok"],
            "attempts": submitted.get("attempts"),
            "error": submitted.get("error"),
        }

    def retry_task(self, task_id: str, token: Optional[str] = None, payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        self._authorize(token)
        task = self.store.get_task(task_id)
        if task["state"] in ("delivered", "failed"):
            return {"task": task, "resubmitted": False, "reason": f"terminal:{task['state']}"}
        command = dict(task["detail"].get("command") or {})
        if not command:
            raise ConflictError("task_malformed", "task has no command")
        release = self.store.get_release(task["release_id"])
        decision = self.store.get_decision(task["decision_id"])
        # A superseded or non-allowed decision must never be retried into the
        # executor: a frozen regular release stays frozen.
        if decision["superseded"] or decision["status"] != ReleaseStatus.ALLOWED.value:
            self.store.set_task_state(task_id, "cancelled", self.clock(), {"reason": "decision_not_effective"})
            raise ConflictError(
                "decision_not_effective",
                "the decision backing this task is no longer allowed",
                decision_id=decision["id"],
                superseded=decision["superseded"],
                status=decision["status"],
            )
        if release["lane"] != command.get("lane"):
            raise ConflictError("lane_mismatch", "task lane does not match release lane")
        submitted = self.executor.submit(command)
        at = self.clock()
        if submitted["ok"]:
            self.store.set_task_state(task_id, "delivered", at, {"executor": submitted.get("receipt"), "retries": task["detail"].get("retries", 0) + 1})
        else:
            self.store.set_task_state(task_id, "failed" if submitted.get("permanent") else "queued", at, {"error": submitted.get("error")})
        return {"task": self.store.get_task(task_id), "resubmitted": True, "ok": submitted["ok"], "attempts": submitted.get("attempts")}

    def receive_receipt(self, payload: dict[str, Any], token: Optional[str] = None) -> dict[str, Any]:
        self._authorize(token)
        receipt_id = require_str(payload, "receipt_id", max_len=200)
        task_id = require_str(payload, "task_id")
        state = str(payload.get("state", "delivered")).lower()
        if state not in ("delivered", "failed", "reconciled"):
            raise ValidationError("invalid_state", "state must be delivered, failed or reconciled", field="state")
        task = self.store.get_task(task_id)
        result = self.store.record_receipt(
            receipt_id=receipt_id,
            task_id=task_id,
            release_id=task["release_id"],
            state=state,
            payload=payload,
            received_at=self.clock(),
        )
        return {
            "receipt_id": receipt_id,
            "duplicate": result["duplicate"],
            "task_state": result["task_state"],
            "release_id": task["release_id"],
        }

    def release_detail(self, release_id: str, token: Optional[str] = None) -> dict[str, Any]:
        self._authorize(token)
        release = self.store.get_release(release_id)
        decisions = [
            self.store.get_decision(row["id"])
            for row in self.store._conn.execute(
                "SELECT id FROM decisions WHERE release_id=? ORDER BY evaluated_at, rowid", (release_id,)
            ).fetchall()
        ]
        tasks = self.store.tasks_for_release(release_id)
        for task in tasks:
            task["receipts"] = self.store.receipts_for_task(task["id"])
        return {"release": release, "decisions": decisions, "tasks": tasks}

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "now": self.clock(),
            "services": sorted(self.config.services),
            "default_gap_policy": self.config.default_gap_policy,
            "executor_configured": bool(self.config.executor.base_url),
            "counts": self.store.counts(),
        }


def build_gate_server(
    app: GateApp,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
) -> ThreadingHTTPServer:
    router = Router()

    def _token(handler: BaseHTTPRequestHandler) -> Optional[str]:
        header = handler.headers.get("authorization") or ""
        if header.lower().startswith("bearer "):
            return header[7:].strip()
        return handler.headers.get("x-api-token")

    def ingest(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 202, app.ingest(body, _token(handler)))

    def delete_sample(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        kind = query.get("kind", ["total"])[0]
        json_response(handler, 200, app.delete_sample(params["service"], int(params["bucket_start"]), kind, _token(handler)))

    def evaluate(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        lane = query.get("lane", ["regular"])[0]
        if lane not in ("regular", "emergency"):
            raise ValidationError("invalid_lane", "lane must be regular or emergency", field="lane")
        gap_policy = query.get("gap_policy", [None])[0]
        as_of = None
        if "as_of" in query:
            as_of = query_int(query, "as_of", app.clock())
        json_response(handler, 200, app.evaluate(params["service"], lane, gap_policy=gap_policy, as_of=as_of))

    def create_release(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 201, app.create_release(body, _token(handler)))

    def decide_release(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        result = app.decide_release(params["release_id"], body, _token(handler))
        status = 200 if result["decision"]["status"] != "pending" else 202
        headers = {}
        if result["decision"].get("retry_at"):
            headers["retry-after"] = str(max(0, result["decision"]["retry_at"] - app.clock()))
        json_response(handler, status, result, headers)

    def release_detail(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 200, app.release_detail(params["release_id"], _token(handler)))

    def retry_task(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 200, app.retry_task(params["task_id"], _token(handler), body))

    def receipt(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        result = app.receive_receipt(body, _token(handler))
        json_response(handler, 200, result)

    def health(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 200, app.health())

    def audit(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 200, {"entries": app.store.audit_entries(query_int(query, "limit", 100))})

    router.add("POST", "/v1/samples", ingest)
    router.add("GET", "/v1/services/{service}/budget", evaluate)
    router.add("POST", "/v1/services/{service}/samples/{bucket_start}/delete", delete_sample)
    router.add("POST", "/v1/releases", create_release)
    router.add("POST", "/v1/releases/{release_id}/decide", decide_release)
    router.add("GET", "/v1/releases/{release_id}", release_detail)
    router.add("POST", "/v1/tasks/{task_id}/retry", retry_task)
    router.add("POST", "/v1/receipts", receipt)
    router.add("GET", "/v1/audit", audit)
    router.add("GET", "/healthz", health)

    class Handler(JsonHTTPRequestHandler):
        pass

    Handler.router = router
    return ThreadingHTTPServer((host, port), Handler)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Rolling-error-budget release gate")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--config", default=os.environ.get("GATE_CONFIG", "services.yaml"))
    parser.add_argument("--db", default=os.environ.get("GATE_DB", ":memory:"))
    parser.add_argument("--executor-url", default=os.environ.get("EXECUTOR_URL"))
    parser.add_argument("--no-dispatch", action="store_true", help="decide but never contact the executor")
    args = parser.parse_args(argv)
    config = GateConfig.from_file(args.config, executor_overrides={"base_url": args.executor_url} if args.executor_url else None)
    if not config.services:
        print(f"warning: no services loaded from {args.config}")
    store = Store(args.db)
    app = GateApp(store, config, auto_dispatch=not args.no_dispatch)
    server = build_gate_server(app, host=args.host, port=args.port)
    print(f"release gate listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
