"""Small helpers shared by the gate and executor HTTP servers."""

from __future__ import annotations

import json
import re
from http.server import BaseHTTPRequestHandler
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, urlsplit


class BadJson(Exception):
    pass


def read_json(handler: BaseHTTPRequestHandler) -> dict[str, Any]:
    length = int(handler.headers.get("content-length") or 0)
    if length <= 0:
        return {}
    if length > 4 * 1024 * 1024:
        raise BadJson("request body too large")
    raw = handler.rfile.read(length)
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise BadJson(f"invalid JSON: {exc.msg}") from exc
    if not isinstance(parsed, dict):
        raise BadJson("JSON body must be an object")
    return parsed


def json_response(handler: BaseHTTPRequestHandler, status: int, payload: Any, headers: Optional[dict[str, str]] = None) -> None:
    body = json.dumps(payload, default=str).encode()
    handler.send_response(status)
    handler.send_header("content-type", "application/json")
    handler.send_header("content-length", str(len(body)))
    for key, value in (headers or {}).items():
        handler.send_header(key, value)
    handler.end_headers()
    handler.wfile.write(body)


def error_response(handler: BaseHTTPRequestHandler, status: int, code: str, message: str, **details: Any) -> None:
    payload: dict[str, Any] = {"error": code, "message": message}
    if details:
        payload["details"] = details
    json_response(handler, status, payload)


ROUTE_PARAM = re.compile(r"\{([a-z_]+)\}")


class Router:
    """Tiny path router matching ``/path/{param}`` templates."""

    def __init__(self) -> None:
        self._routes: list[tuple[str, re.Pattern[str], Callable[..., Any]]] = []

    def add(self, method: str, template: str, handler: Callable[..., Any]) -> None:
        names = ROUTE_PARAM.findall(template)
        pattern = ROUTE_PARAM.sub(lambda m: f"(?P<{m.group(1)}>[^/]+)", template)
        self._routes.append((method.upper(), re.compile(f"^{pattern}$"), handler))

    def match(self, method: str, path: str) -> Optional[tuple[Callable[..., Any], dict[str, str]]]:
        for verb, pattern, handler in self._routes:
            if verb != method.upper():
                continue
            found = pattern.match(path)
            if found:
                return handler, found.groupdict()
        return None

    def allows(self, path: str) -> list[str]:
        return [verb for verb, pattern, _ in self._routes if pattern.match(path)]


def split_url(path: str) -> tuple[str, dict[str, list[str]]]:
    parts = urlsplit(path)
    return parts.path, parse_qs(parts.query)


def query_int(query: dict[str, list[str]], key: str, default: int) -> int:
    if key not in query:
        return default
    try:
        return int(query[key][0])
    except (ValueError, IndexError):
        return default


class JsonHTTPRequestHandler(BaseHTTPRequestHandler):
    server_version = "release-gate/1.0"
    router: Router
    dispatch_extra: Callable[..., Any] | None = None

    def log_message(self, fmt: str, *args: Any) -> None:  # keep stdout for the CLI
        return

    def _handle(self, method: str) -> None:
        path, query = split_url(self.path)
        match = self.router.match(method, path)
        if match is None:
            allowed = self.router.allows(path)
            if allowed:
                error_response(self, 405, "method_not_allowed", f"allowed: {', '.join(allowed)}")
            else:
                error_response(self, 404, "not_found", f"no route for {path}")
            return
        handler, params = match
        try:
            body = read_json(self) if method.upper() in ("POST", "PUT", "PATCH") else {}
        except BadJson as exc:
            error_response(self, 400, "invalid_json", str(exc))
            return
        try:
            handler(self, body, params, query)
        except Exception as exc:  # map domain errors, never leak stack traces
            from .model import GateError

            if isinstance(exc, GateError):
                error_response(self, exc.http_status, exc.code, exc.message, **exc.details)
            else:
                import os
                import traceback

                if os.environ.get("GATE_DEBUG"):
                    traceback.print_exc()
                error_response(self, 500, "internal_error", type(exc).__name__, detail=str(exc))

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    def do_PUT(self) -> None:
        self._handle("PUT")
