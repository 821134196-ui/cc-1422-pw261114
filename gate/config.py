"""Service registry and budget configuration.

A bare ``services.yaml`` is parsed with PyYAML when available and otherwise
with a small built-in parser covering the subset this file uses (nested
mappings, scalars, inline lists).  The gate therefore has no runtime
dependency beyond the standard library.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, Optional

from .model import ValidationError


@dataclass
class ServiceConfig:
    name: str
    window_seconds: int
    bucket_seconds: int               # monitoring sample granularity
    target: float                     # SLO target, fraction of good events
    warning_at: float                 # remaining budget fraction -> warning
    freeze_at: float                  # remaining budget fraction -> exhausted
    min_events: int                   # below this the window is UNKNOWN
    settle_seconds: int               # max late-arrival grace used by WAIT
    freeze_seconds: int               # hard freeze horizon before forced decision
    gap_policy: str = "freeze"        # default handling of holes
    emergency_target: float = 1.0     # emergency lane (zero-error policy)
    emergency_window_seconds: int = 0  # 0 = same as regular
    late_reports_max_age_seconds: int = 86400

    def window(self, lane: str = "regular") -> int:
        if lane == "emergency" and self.emergency_window_seconds:
            return self.emergency_window_seconds
        return self.window_seconds

    def target_for(self, lane: str = "regular") -> float:
        return self.emergency_target if lane == "emergency" else self.target

    def to_public(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "window_seconds": self.window_seconds,
            "bucket_seconds": self.bucket_seconds,
            "target": self.target,
            "warning_at": self.warning_at,
            "freeze_at": self.freeze_at,
            "min_events": self.min_events,
            "settle_seconds": self.settle_seconds,
            "freeze_seconds": self.freeze_seconds,
            "gap_policy": self.gap_policy,
            "emergency_target": self.emergency_target,
            "emergency_window_seconds": self.emergency_window_seconds,
            "late_reports_max_age_seconds": self.late_reports_max_age_seconds,
        }


def _strip_inline_comment(raw: str) -> str:
    """Remove a trailing ``# ...`` comment that is outside quotes."""
    raw = raw.rstrip()
    in_single = in_double = False
    for i, ch in enumerate(raw):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double and i > 0 and raw[i - 1] in " \t":
            return raw[:i].rstrip()
    return raw


def _plain_scalar(raw: str) -> Any:
    raw = _strip_inline_comment(raw).strip()
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in "\"'":
        return raw[1:-1]
    lowered = raw.lower()
    if lowered in ("true", "yes"):
        return True
    if lowered in ("false", "no"):
        return False
    if lowered in ("null", "none", "~") or not raw:
        return "" if not raw else None
    for parse in (int, float):
        try:
            return parse(raw)
        except ValueError:
            continue
    if raw.startswith("[") and raw.endswith("]"):
        inner = raw[1:-1].strip()
        return [] if not inner else [_plain_scalar(p) for p in inner.split(",")]
    return raw


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _parse_mapping(lines: list[tuple[int, str]], start: int, indent: int) -> tuple[dict[str, Any], int]:
    result: dict[str, Any] = {}
    i = start
    while i < len(lines):
        line_indent, text = lines[i]
        if line_indent < indent:
            break
        if line_indent > indent:
            raise ValidationError("bad_config", f"unexpected indentation: {text!r}")
        if ":" not in text:
            raise ValidationError("bad_config", f"expected 'key: value', got {text!r}")
        key, _, rest = text.partition(":")
        key, rest = key.strip(), rest.strip()
        if rest:
            result[key] = _plain_scalar(rest)
            i += 1
            continue
        j = i + 1
        if j >= len(lines) or lines[j][0] < indent + 2:
            result[key] = {}
            i = j
            continue
        result[key], i = _parse_mapping(lines, j, lines[j][0])
    return result, i


def parse_yaml_text(text: str) -> dict[str, Any]:
    lines: list[tuple[int, str]] = []
    for raw in text.splitlines():
        stripped = raw.rstrip()
        content = stripped.lstrip()
        if not content or content.startswith("#") or content == "---":
            continue
        lines.append((_indent(stripped), content))
    block, _ = _parse_mapping(lines, 0, lines[0][0] if lines else 0)
    return block


def _load_raw(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        text = handle.read()
    try:
        import yaml  # type: ignore
    except ImportError:
        return parse_yaml_text(text)
    return yaml.safe_load(text) or {}


def load_services(path: Optional[str]) -> dict[str, ServiceConfig]:
    if not path or not os.path.exists(path):
        return {}
    raw = _load_raw(path)
    services_raw = raw.get("services", raw)
    if not isinstance(services_raw, dict):
        raise ValidationError("bad_config", "services block must be a mapping")
    services: dict[str, ServiceConfig] = {}
    for name, cfg in services_raw.items():
        if not isinstance(cfg, dict):
            raise ValidationError("bad_config", f"service {name} must be a mapping")
        try:
            services[name] = ServiceConfig(
                name=name,
                window_seconds=int(cfg["window_seconds"]),
                bucket_seconds=int(cfg.get("bucket_seconds", 60)),
                target=float(cfg["target"]),
                warning_at=float(cfg.get("warning_at", 0.25)),
                freeze_at=float(cfg.get("freeze_at", 0.0)),
                min_events=int(cfg.get("min_events", 100)),
                settle_seconds=int(cfg.get("settle_seconds", 900)),
                freeze_seconds=int(cfg.get("freeze_seconds", 3600)),
                gap_policy=str(cfg.get("gap_policy", "freeze")),
                emergency_target=float(
                    cfg.get("emergency_target", cfg.get("target"))
                ),
                emergency_window_seconds=int(cfg.get("emergency_window_seconds", 0)),
                late_reports_max_age_seconds=int(cfg.get("late_reports_max_age_seconds", 86400)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValidationError("bad_config", f"service {name}: {exc}") from exc
        c = services[name]
        if not 0.0 < c.target <= 1.0:
            raise ValidationError("bad_config", f"service {name}: target must be in (0, 1]")
        if not 0.0 < c.emergency_target <= 1.0:
            raise ValidationError("bad_config", f"service {name}: emergency_target must be in (0, 1]")
        if not 0.0 <= c.freeze_at <= c.warning_at < 1.0:
            raise ValidationError(
                "bad_config", f"service {name}: need 0 <= freeze_at <= warning_at < 1"
            )
        if c.window_seconds <= 0 or c.settle_seconds < 0 or c.freeze_seconds < 0:
            raise ValidationError("bad_config", f"service {name}: invalid window/settle/freeze")
    return services
