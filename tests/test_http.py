"""End-to-end HTTP tests over real sockets for the gate and the executor."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request

import pytest

from gate.config import ServiceConfig
from gate.executor import ExecutionState, build_executor_server
from gate.executor_client import ExecutorConfig, ExecutorClient
from gate.server import GateApp, GateConfig, build_gate_server
from gate.store import Store
from tests.helpers import aligned_starts


def _serve(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, server.server_port, thread


def _call(method, url, payload=None, token=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("content-type", "application/json")
    if token:
        req.add_header("authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            return response.status, json.loads(response.read().decode() or "{}"), dict(response.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode() or "{}"), dict(exc.headers)


@pytest.fixture
def live_gate():
    cfg = ServiceConfig(
        name="checkout", window_seconds=3600, bucket_seconds=300, target=0.999,
        warning_at=0.25, freeze_at=0.0, min_events=100, settle_seconds=900,
        freeze_seconds=1800, gap_policy="freeze", emergency_window_seconds=600,
    )
    now = [100_200]
    store = Store(":memory:")
    config = GateConfig(
        services={"checkout": cfg},
        executor=ExecutorConfig(base_url="", max_attempts=1),
        api_token="secret",
        default_gap_policy="freeze",
    )
    app = GateApp(store, config, clock=lambda: now[0], auto_dispatch=True)
    server, port, thread = _serve(build_gate_server(app, port=0))
    base = f"http://127.0.0.1:{port}"
    starts = aligned_starts(cfg.window_seconds, cfg.bucket_seconds, now[0])
    yield {"base": base, "app": app, "now": now, "starts": starts, "cfg": cfg}
    server.shutdown()
    server.server_close()
    store.close()


def _ingest(base, bucket, kind, value, token="secret"):
    return _call("POST", base + "/v1/samples", {
        "service": "checkout", "bucket_start": bucket, "kind": kind, "value": value,
    }, token=token)


def test_http_auth_required(live_gate):
    base = live_gate["base"]
    status, body, _ = _ingest(base, live_gate["starts"][0], "total", 10, token=None)
    assert status == 401 and body["error"] == "unauthorized"


def test_http_ingest_and_budget(live_gate):
    base, starts = live_gate["base"], live_gate["starts"]
    for b in starts:
        assert _ingest(base, b, "total", 1000, "bad" and "secret")[0] == 202
        assert _ingest(base, b, "bad", 0)[0] == 202
    status, body, _ = _call("GET", base + "/v1/services/checkout/budget", token="secret")
    assert status == 200 and body["status"] == "allowed"


def test_http_unknown_service(live_gate):
    status, body, _ = _call("GET", live_gate["base"] + "/v1/services/nope/budget", token="secret")
    assert status == 404 and body["error"] == "unknown_service"


def test_http_unknown_route(live_gate):
    status, body, _ = _call("GET", live_gate["base"] + "/v1/nope", token="secret")
    assert status == 404 and body["error"] == "not_found"


def test_http_misaligned_bucket_rejected(live_gate):
    status, body, _ = _ingest(live_gate["base"], live_gate["starts"][0] + 1, "total", 10)
    assert status == 400 and body["error"] == "misaligned_bucket"


def test_http_pending_returns_202_and_retry_after(live_gate):
    base, starts = live_gate["base"], live_gate["starts"]
    # all buckets except the newest completed one -> WAIT holds
    for b in starts[:-1]:
        _ingest(base, b, "total", 1000)
        _ingest(base, b, "bad", 0)
    status, body, headers = _call(
        "GET", base + "/v1/services/checkout/budget?gap_policy=wait", token="secret"
    )
    assert body["status"] == "pending"
    assert isinstance(body["retry_at"], int) and body["retry_at"] > live_gate["now"][0]
    # Release decide also surfaces 202 for a pending release.
    _, rel, _ = _call("POST", base + "/v1/releases", {"service": "checkout", "version": "v1"}, token="secret")
    status, decision, headers = _call(
        "POST", base + f"/v1/releases/{rel['id']}/decide", {"gap_policy": "wait"}, token="secret"
    )
    assert status == 202
    assert decision["decision"]["status"] == "pending"
    assert "Retry-After" in headers or "retry-after" in headers


def test_http_release_flow_and_detail(live_gate):
    base, starts = live_gate["base"], live_gate["starts"]
    for b in starts:
        _ingest(base, b, "total", 1000)
        _ingest(base, b, "bad", 0)
    _, rel, _ = _call("POST", base + "/v1/releases",
                      {"service": "checkout", "version": "v2", "lane": "regular"}, token="secret")
    status, decision, _ = _call("POST", base + f"/v1/releases/{rel['id']}/decide", {}, token="secret")
    assert status == 200 and decision["decision"]["status"] == "allowed"
    _, detail, _ = _call("GET", base + f"/v1/releases/{rel['id']}", token="secret")
    assert detail["release"]["version"] == "v2"
    assert detail["decisions"][0]["status"] == "allowed"


def test_http_emergency_requires_incident(live_gate):
    status, body, _ = _call("POST", live_gate["base"] + "/v1/releases",
                            {"service": "checkout", "version": "h", "lane": "emergency"}, token="secret")
    assert status == 400 and body["error"] == "incident_required"


@pytest.fixture
def live_executor():
    state = ExecutionState()
    server, port, thread = _serve(build_executor_server(state, port=0))
    yield {"base": f"http://127.0.0.1:{port}", "state": state}
    server.shutdown()
    server.server_close()


def test_executor_http_idempotent(live_executor):
    payload = dict(receipt_id="rcpt_1", action="promote", service="checkout",
                   version="v1", lane="regular", release_id="rel_1", decision_id="dec_1")
    status, body, _ = _call("POST", live_executor["base"] + "/execute", payload)
    assert status == 200 and body["outcome"] == "applied"
    status, body, _ = _call("POST", live_executor["base"] + "/execute", payload)
    assert status == 200 and body["outcome"] == "duplicate"
    _, record, _ = _call("GET", live_executor["base"] + "/commands/rcpt_1")
    assert record["state"] == "applied"
    assert record["attempts"] == 2


def test_executor_http_conflict(live_executor):
    payload = dict(receipt_id="rcpt_1", action="promote", service="checkout",
                   version="v1", lane="regular", release_id="rel_1", decision_id="dec_1")
    _call("POST", live_executor["base"] + "/execute", payload)
    status, body, _ = _call("POST", live_executor["base"] + "/execute", {**payload, "version": "v2"})
    assert status == 409


def test_gate_against_live_executor(live_gate, live_executor):
    """The gate's real urllib client talks to the real executor server."""
    base, starts = live_gate["base"], live_gate["starts"]
    for b in starts:
        _ingest(base, b, "total", 1000)
        _ingest(base, b, "bad", 0)
    app = live_gate["app"]
    app.config.executor = ExecutorConfig(base_url=live_executor["base"], max_attempts=2)
    app.executor = ExecutorClient(app.config.executor, sleeper=lambda _s: None)
    _, rel, _ = _call("POST", base + "/v1/releases", {"service": "checkout", "version": "v3"}, token="secret")
    _, out, _ = _call("POST", base + f"/v1/releases/{rel['id']}/decide", {}, token="secret")
    assert out["decision"]["status"] == "allowed"
    assert out["dispatch"]["dispatched"] is True and out["dispatch"]["ok"] is True
    receipt_id = out["dispatch"]["receipt_id"]
    _, record, _ = _call("GET", live_executor["base"] + f"/commands/{receipt_id}")
    assert record["state"] == "applied" and record["version"] == "v3"
