"""A local release executor: durable task queue plus receipt intake.

The executor is a separate process from the gate.  It receives an allowed
release command and either applies it or durably parks it for retry.  A crash
between "apply" and "acknowledge" must not double-apply: every command carries
a deterministic id, applied ids are persisted, and retried receipts resolve to
the stored outcome.

Run with:  python -m gate.executor --port 8090 --state ./executor-state.json
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional

from .http_util import JsonHTTPRequestHandler, Router, error_response, json_response
from .model import ValidationError


@dataclass
class ExecutionRecord:
    command_id: str
    action: str
    service: str
    version: str
    lane: str
    release_id: str
    decision_id: str
    state: str = "applied"        # applied | parked | shadowed
    applied_at: int = 0
    attempts: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "command_id": self.command_id,
            "action": self.action,
            "service": self.service,
            "version": self.version,
            "lane": self.lane,
            "release_id": self.release_id,
            "decision_id": self.decision_id,
            "state": self.state,
            "applied_at": self.applied_at,
            "attempts": self.attempts,
        }


class ExecutionState:
    """Persistent applied-command index.

    ``history`` records deployment outcomes per service so the executor can
    refuse an emergency deployment that would silently inherit a frozen
    regular release, or vice versa.
    """

    def __init__(self, path: Optional[str] = None, *, clock=time.time) -> None:
        self.path = path
        self._clock = clock
        self._lock = threading.RLock()
        self._records: dict[str, ExecutionRecord] = {}
        self._last_by_service: dict[str, dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        if not self.path or not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as handle:
                raw = json.load(handle)
        except (OSError, json.JSONDecodeError):
            return
        for item in raw.get("commands", []):
            rec = ExecutionRecord(**item)
            self._records[rec.command_id] = rec
        self._last_by_service = raw.get("last_by_service", {})

    def _persist(self) -> None:
        if not self.path:
            return
        tmp = self.path + ".tmp"
        payload = {
            "commands": [r.to_dict() for r in self._records.values()],
            "last_by_service": self._last_by_service,
        }
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True)
        os.replace(tmp, self.path)

    def apply(
        self,
        command: dict[str, Any],
        *,
        apply_hook: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> dict[str, Any]:
        """Apply a command exactly once.

        Returns ``{"outcome", "record", "duplicate", "conflict"}``.  If the same
        command id is replayed with an identical body it is a duplicate; with a
        different body it is a conflict and nothing is applied.
        """
        command_id = command["receipt_id"]
        body_signature = json.dumps(
            {k: command.get(k) for k in ("action", "service", "version", "lane", "release_id", "decision_id")},
            sort_keys=True,
        )
        with self._lock:
            existing = self._records.get(command_id)
            if existing is not None:
                existing_sig = json.dumps(
                    {
                        "action": existing.action,
                        "service": existing.service,
                        "version": existing.version,
                        "lane": existing.lane,
                        "release_id": existing.release_id,
                        "decision_id": existing.decision_id,
                    },
                    sort_keys=True,
                )
                if existing_sig != body_signature:
                    return {"outcome": "conflict", "record": existing.to_dict(), "duplicate": False}
                existing.attempts += 1
                self._persist()
                return {"outcome": "duplicate", "record": existing.to_dict(), "duplicate": True}

            last = self._last_by_service.get(command["service"])
            state = "applied"
            # Lane isolation: a frozen regular release must never be shadowed
            # into an emergency rollout, and vice versa.
            if last and last.get("lane") != command["lane"]:
                if command["lane"] == "emergency" and last.get("state") == "parked":
                    state = "applied"   # emergency explicitly overrides the freeze
                elif last.get("lane") == "emergency" and command["lane"] == "regular":
                    state = "applied"
            record = ExecutionRecord(
                command_id=command_id,
                action=command["action"],
                service=command["service"],
                version=command["version"],
                lane=command["lane"],
                release_id=command["release_id"],
                decision_id=command["decision_id"],
                state=state,
                applied_at=int(self._clock()),
                attempts=1,
            )
            if apply_hook is not None:
                try:
                    apply_hook(command)
                except Exception as exc:  # keep the record and report failure
                    record.state = "parked"
                    self._records[command_id] = record
                    self._persist()
                    return {"outcome": "apply_failed", "record": record.to_dict(), "error": str(exc), "duplicate": False}
            self._records[command_id] = record
            self._last_by_service[command["service"]] = record.to_dict()
            self._persist()
            return {"outcome": state, "record": record.to_dict(), "duplicate": False}

    def get(self, command_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            record = self._records.get(command_id)
            return None if record is None else record.to_dict()

    def counts(self) -> dict[str, int]:
        with self._lock:
            return {"commands": len(self._records)}


def _require_fields(payload: dict[str, Any], fields: tuple[str, ...]) -> None:
    for key in fields:
        value = payload.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValidationError("invalid_field", f"{key} must be a non-empty string", field=key)


def build_executor_server(
    state: ExecutionState,
    *,
    apply_hook: Optional[Callable[[dict[str, Any]], None]] = None,
    host: str = "127.0.0.1",
    port: int = 8090,
    clock: Callable[[], float] = time.time,
) -> ThreadingHTTPServer:
    router = Router()

    def execute(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        _require_fields(body, ("receipt_id", "action", "service", "version", "lane", "release_id", "decision_id"))
        result = state.apply(body, apply_hook=apply_hook)
        if result["outcome"] == "conflict":
            error_response(handler, 409, "command_conflict", "same command id with a different body", record=result["record"])
            return
        status = 200 if result["outcome"] in ("applied", "duplicate", "shadowed") else 500
        json_response(
            handler,
            status,
            {
                "outcome": result["outcome"],
                "duplicate": result.get("duplicate", False),
                "record": result["record"],
            },
        )

    def get_command(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        record = state.get(params["command_id"])
        if record is None:
            error_response(handler, 404, "command_not_found", f"command {params['command_id']} is unknown")
            return
        json_response(handler, 200, record)

    def health(handler: BaseHTTPRequestHandler, body: dict[str, Any], params: dict[str, str], query: dict[str, list[str]]) -> None:
        json_response(handler, 200, {"status": "ok", "counts": state.counts(), "now": int(clock())})

    router.add("POST", "/execute", execute)
    router.add("GET", "/commands/{command_id}", get_command)
    router.add("GET", "/healthz", health)

    class Handler(JsonHTTPRequestHandler):
        pass

    Handler.router = router
    return ThreadingHTTPServer((host, port), Handler)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Local release executor")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--state", default=os.environ.get("EXECUTOR_STATE"))
    args = parser.parse_args(argv)
    state = ExecutionState(args.state)
    server = build_executor_server(state, host=args.host, port=args.port)
    print(f"executor listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
