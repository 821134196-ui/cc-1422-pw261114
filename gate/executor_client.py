"""Receipt handling for the local release executor.

The executor is another process reachable over HTTP (see ``executor.py``).  This
module owns the client side: rendering an idempotent command, assigning a
stable receipt id, sending it with bounded retries, and reconciling late or
repeated receipts without double-applying them.
"""

from __future__ import annotations

import hashlib
import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .model import GateError


@dataclass
class ExecutorConfig:
    base_url: str = ""
    timeout_seconds: float = 3.0
    max_attempts: int = 3
    backoff_seconds: float = 0.5
    idempotency_key: str = ""

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "ExecutorConfig":
        raw = raw or {}
        return cls(
            base_url=str(raw.get("base_url", "")),
            timeout_seconds=float(raw.get("timeout_seconds", 3.0)),
            max_attempts=int(raw.get("max_attempts", 3)),
            backoff_seconds=float(raw.get("backoff_seconds", 0.5)),
            idempotency_key=str(raw.get("idempotency_key", "")),
        )


def command_for(decision: dict[str, Any], release: dict[str, Any]) -> dict[str, Any]:
    """The exact command an executor must carry out for an allowed release."""
    service = release["service"]
    version = release["version"]
    lane = release["lane"]
    if lane == "emergency":
        action = "deploy-emergency"
    else:
        action = "promote"
    return {
        "action": action,
        "service": service,
        "version": version,
        "lane": lane,
        "release_id": release["id"],
        "decision_id": decision["id"],
        "valid_until": decision.get("valid_until", 0),
    }


def receipt_id_for(command: dict[str, Any]) -> str:
    """Deterministic id so a retry addresses the same receipt."""
    body = json.dumps(
        {k: command.get(k) for k in ("action", "service", "version", "lane", "release_id", "decision_id")},
        sort_keys=True,
        separators=(",", ":"),
    )
    return "rcpt_" + hashlib.sha256(body.encode()).hexdigest()[:20]


class ExecutorError(GateError):
    http_status = 502


class ExecutorClient:
    """HTTP client with retries and idempotent receipt ids.

    ``transport`` is injectable so tests can simulate flaky delivery, while the
    production path uses urllib.  ``on_attempt`` observes every attempt for
    observability in tests.
    """

    def __init__(
        self,
        config: ExecutorConfig,
        *,
        transport: Optional[Callable[[str, dict[str, Any], float], tuple[int, dict[str, Any]]]] = None,
        sleeper: Callable[[float], None] = time.sleep,
        on_attempt: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> None:
        self.config = config
        self._transport = transport or self._urllib_transport
        self._sleep = sleeper
        self._on_attempt = on_attempt

    def _urllib_transport(self, url: str, payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, Any]]:
        data = json.dumps(payload).encode()
        request = urllib.request.Request(
            url, data=data, headers={"content-type": "application/json"}, method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body = response.read().decode() or "{}"
                return response.status, json.loads(body)
        except urllib.error.HTTPError as exc:
            body = exc.read().decode() or "{}"
            try:
                parsed = json.loads(body)
            except json.JSONDecodeError:
                parsed = {"raw": body}
            return exc.code, parsed

    def submit(self, command: dict[str, Any]) -> dict[str, Any]:
        """Deliver a command, retrying transient failures with the same receipt id."""
        if not self.config.base_url:
            return {"ok": False, "error": "executor_unconfigured", "attempts": 0}
        receipt_id = command.get("receipt_id") or receipt_id_for(command)
        payload = {**command, "receipt_id": receipt_id}
        url = self.config.base_url.rstrip("/") + "/execute"
        last_error: Any = None
        for attempt in range(1, max(1, self.config.max_attempts) + 1):
            stage = {"attempt": attempt, "receipt_id": receipt_id}
            try:
                status, body = self._transport(url, payload, self.config.timeout_seconds)
            except Exception as exc:  # network-level failure
                stage.update({"outcome": "transport_error", "error": str(exc)})
                last_error = str(exc)
                status, body = 0, {}
            else:
                stage.update({"outcome": "response", "status": status})
                if 200 <= status < 300:
                    if self._on_attempt:
                        self._on_attempt(stage)
                    return {"ok": True, "receipt": body, "attempts": attempt, "receipt_id": receipt_id}
                last_error = body.get("error") if isinstance(body, dict) else body
                # 4xx (other than 408/429) is permanent: do not retry.
                if 400 <= status < 500 and status not in (408, 429):
                    if self._on_attempt:
                        self._on_attempt(stage)
                    return {
                        "ok": False,
                        "error": last_error or f"http_{status}",
                        "permanent": True,
                        "attempts": attempt,
                        "receipt_id": receipt_id,
                    }
            if self._on_attempt:
                self._on_attempt(stage)
            if attempt < self.config.max_attempts:
                self._sleep(self.config.backoff_seconds * (2 ** (attempt - 1)))
        return {
            "ok": False,
            "error": last_error or "exhausted_retries",
            "permanent": False,
            "attempts": self.config.max_attempts,
            "receipt_id": receipt_id,
        }
