"""An end-to-end scenario against real gate + executor HTTP servers.

Scenario
--------
1. A healthy window is reported and a regular release is allowed and dispatched.
2. The executor receives it, then the receipt is delivered twice (at-least-once).
3. A monitoring hole appears and the regular lane freezes.
4. An incident-scoped emergency release passes on its own short window and is
   dispatched with the emergency action — while the regular release stays denied.
5. The hole is backfilled; the regular lane recovers on re-evaluation.

Run:  python3 examples/scenario.py
"""

from __future__ import annotations

import json
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gate.config import ServiceConfig
from gate.executor import ExecutionState, build_executor_server
from gate.executor_client import ExecutorConfig, ExecutorClient
from gate.server import GateApp, GateConfig, build_gate_server
from gate.store import Store


def start(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return f"http://127.0.0.1:{server.server_port}"


def call(base, method, path, payload=None):
    import urllib.request

    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    if data is not None:
        req.add_header("content-type", "application/json")
    req.add_header("authorization", "Bearer secret")
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.loads(response.read().decode())


def aligned(window, bucket, now):
    start = -(-(now - window) // bucket) * bucket
    return list(range(start, now, bucket))


def main() -> int:
    cfg = ServiceConfig(
        name="checkout", window_seconds=3600, bucket_seconds=300, target=0.999,
        warning_at=0.25, freeze_at=0.0, min_events=200, settle_seconds=900,
        freeze_seconds=1800, gap_policy="freeze", emergency_window_seconds=900,
    )
    now = [100_200]
    gate_config = GateConfig(
        services={"checkout": cfg},
        executor=ExecutorConfig(max_attempts=3, backoff_seconds=0),
        api_token="secret",
    )
    store = Store(":memory:")
    app = GateApp(store, gate_config, clock=lambda: now[0], auto_dispatch=True)
    executor_state = ExecutionState()
    executor_server = build_executor_server(executor_state, port=0)
    executor_url = start(executor_server)
    gate_config.executor = ExecutorConfig(base_url=executor_url, max_attempts=3, backoff_seconds=0)
    app.executor = ExecutorClient(gate_config.executor, sleeper=lambda _s: None)
    gate_server = build_gate_server(app, port=0)
    gate_url = start(gate_server)

    starts = aligned(cfg.window_seconds, cfg.bucket_seconds, now[0])
    for b in starts:
        call(gate_url, "POST", "/v1/samples", {"service": "checkout", "bucket_start": b, "kind": "total", "value": 1000})
        call(gate_url, "POST", "/v1/samples", {"service": "checkout", "bucket_start": b, "kind": "bad", "value": 0})

    print("1. healthy window ->", end=" ")
    rel = call(gate_url, "POST", "/v1/releases", {"service": "checkout", "version": "web-1.4"})
    out = call(gate_url, "POST", f"/v1/releases/{rel['id']}/decide", {})
    print(out["decision"]["status"], "| dispatch:", out["dispatch"]["dispatched"], "ok:", out["dispatch"]["ok"])
    receipt_id = out["dispatch"]["receipt_id"]
    task_id = out["dispatch"]["task_id"]

    print("2. receipt replay (at-least-once) ->", end=" ")
    receipt = {"receipt_id": receipt_id, "task_id": task_id, "state": "delivered"}
    print(call(gate_url, "POST", "/v1/receipts", receipt)["duplicate"],
          "duplicate on second delivery:", call(gate_url, "POST", "/v1/receipts", receipt)["duplicate"])

    dropped = starts[3]  # old enough to be past the late-arrival grace
    print(f"3. monitoring hole at bucket {dropped} ->", end=" ")
    for kind in ("total", "bad"):
        call(gate_url, "POST", f"/v1/services/checkout/samples/{dropped}/delete?kind={kind}", {})
    regular = call(gate_url, "POST", f"/v1/releases/{rel['id']}/decide", {"reevaluate": True})
    print("regular", regular["decision"]["status"], regular["decision"]["reason"])

    print("4. emergency release while regular is frozen ->", end=" ")
    now[0] += 300
    em = call(gate_url, "POST", "/v1/releases",
              {"service": "checkout", "version": "web-1.4-hotfix", "lane": "emergency", "incident_id": "INC-77"})
    urgent = aligned(cfg.emergency_window_seconds, cfg.bucket_seconds, now[0])
    for b in urgent:
        call(gate_url, "POST", "/v1/samples", {"service": "checkout", "bucket_start": b, "kind": "total", "value": 900})
        call(gate_url, "POST", "/v1/samples", {"service": "checkout", "bucket_start": b, "kind": "bad", "value": 0})
    em_out = call(gate_url, "POST", f"/v1/releases/{em['id']}/decide", {})
    print(em_out["decision"]["status"], em_out["decision"]["reason"],
          "| executor action:", executor_state.get(em_out["dispatch"]["receipt_id"])["action"])
    # The emergency release does not lift the regular freeze.
    regulagain = call(gate_url, "POST", f"/v1/releases/{rel['id']}/decide", {"reevaluate": True})
    print("   regular still:", regulagain["decision"]["status"], regulagain["decision"]["reason"])

    print("5. hole backfilled ->", end=" ")
    for kind, value in (("total", 1000), ("bad", 0)):
        call(gate_url, "POST", "/v1/samples", {"service": "checkout", "bucket_start": dropped, "kind": kind, "value": value})
    back = call(gate_url, "POST", f"/v1/releases/{rel['id']}/decide", {"reevaluate": True})
    print("regular", back["decision"]["status"], back["decision"]["reason"])

    print("6. audit tail ->")
    for entry in call(gate_url, "GET", "/v1/audit?limit=8")["entries"]:
        print("   ", entry["action"], entry["subject"])

    gate_server.shutdown()
    gate_server.server_close()
    executor_server.shutdown()
    executor_server.server_close()
    store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
