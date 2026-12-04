"""Domain types for the pointwise release gate."""

from __future__ import annotations

import math
from enum import Enum
from typing import Any, Optional


class Lane(str, Enum):
    REGULAR = "regular"
    EMERGENCY = "emergency"


class GapPolicy(str, Enum):
    OPTIMISTIC = "optimistic"  # decide on visible data, ignore holes
    FREEZE = "freeze"          # conservative: unknown data blocks regular lane
    WAIT = "wait"              # defer until data settles, then fall back to freeze


class BudgetStatus(str, Enum):
    HEALTHY = "healthy"
    WARNING = "warning"
    EXHAUSTED = "exhausted"
    UNKNOWN = "unknown"


class ReleaseStatus(str, Enum):
    ALLOWED = "allowed"
    DENIED = "denied"
    PENDING = "pending"


class ReceiptStatus(str, Enum):
    PENDING = "pending"
    DELIVERED = "delivered"
    RECONCILED = "reconciled"


class GateError(Exception):
    http_status = 400

    def __init__(self, code: str, message: str, **details: Any) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details


class ValidationError(GateError):
    http_status = 400


class NotFoundError(GateError):
    http_status = 404


class ConflictError(GateError):
    http_status = 409


class AuthError(GateError):
    http_status = 401


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def require_int(payload: dict, key: str, *, minimum: Optional[int] = None) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValidationError("invalid_field", f"{key} must be an integer", field=key)
    if minimum is not None and value < minimum:
        raise ValidationError("invalid_field", f"{key} must be >= {minimum}", field=key)
    return value


def require_str(payload: dict, key: str, *, max_len: int = 200) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError("invalid_field", f"{key} must be a non-empty string", field=key)
    value = value.strip()
    if len(value) > max_len:
        raise ValidationError("invalid_field", f"{key} is too long", field=key)
    return value
