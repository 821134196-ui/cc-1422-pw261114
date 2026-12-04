"""SQLite persistence: samples, releases, decisions, executor tasks, receipts.

A single connection guarded by a lock keeps the gate simple and safe under the
threaded HTTP server.  All timestamps are integer epoch seconds supplied by the
caller, so tests and the simulator control the clock explicitly.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator, Optional

from .model import ConflictError, NotFoundError

SCHEMA = """
CREATE TABLE IF NOT EXISTS samples (
    service      TEXT NOT NULL,
    bucket_start INTEGER NOT NULL,
    kind         TEXT NOT NULL,
    value        INTEGER NOT NULL,
    revision     INTEGER NOT NULL,
    source       TEXT NOT NULL,
    received_at  INTEGER NOT NULL,
    PRIMARY KEY (service, bucket_start, kind)
);
CREATE TABLE IF NOT EXISTS sample_history (
    service      TEXT NOT NULL,
    bucket_start INTEGER NOT NULL,
    kind         TEXT NOT NULL,
    revision     INTEGER NOT NULL,
    value        INTEGER NOT NULL,
    source       TEXT NOT NULL,
    received_at  INTEGER NOT NULL,
    PRIMARY KEY (service, bucket_start, kind, revision)
);
CREATE TABLE IF NOT EXISTS releases (
    id            TEXT PRIMARY KEY,
    service       TEXT NOT NULL,
    version       TEXT NOT NULL,
    lane          TEXT NOT NULL,
    incident_id   TEXT,
    actor         TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    status        TEXT NOT NULL,
    latest_decision_id TEXT
);
CREATE TABLE IF NOT EXISTS decisions (
    id            TEXT PRIMARY KEY,
    release_id    TEXT NOT NULL,
    lane          TEXT NOT NULL,
    status        TEXT NOT NULL,
    evaluated_at  INTEGER NOT NULL,
    valid_until   INTEGER NOT NULL,
    retry_at      INTEGER,
    policy        TEXT NOT NULL,
    reason        TEXT NOT NULL,
    budget_json   TEXT NOT NULL,
    fingerprint   TEXT NOT NULL,
    superseded    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS tasks (
    id            TEXT PRIMARY KEY,
    release_id    TEXT NOT NULL,
    decision_id   TEXT NOT NULL,
    service       TEXT NOT NULL,
    version       TEXT NOT NULL,
    lane          TEXT NOT NULL,
    state         TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    detail        TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS receipts (
    receipt_id    TEXT PRIMARY KEY,
    task_id       TEXT NOT NULL,
    release_id    TEXT NOT NULL,
    state         TEXT NOT NULL,
    payload_json  TEXT NOT NULL,
    received_at   INTEGER NOT NULL,
    duplicate     INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS audit (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    action     TEXT NOT NULL,
    subject    TEXT NOT NULL,
    details    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_samples_service_bucket ON samples(service, bucket_start);
CREATE INDEX IF NOT EXISTS idx_decisions_release ON decisions(release_id);
"""


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def _dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, default=str)


class Store:
    def __init__(self, path: str = ":memory:", *, clock=time.time) -> None:
        self._lock = threading.RLock()
        self._clock = clock
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    # ------------------------------------------------------------------ audit
    def audit(self, at: int, actor: str, action: str, subject: str, details: Any = None) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT INTO audit(at, actor, action, subject, details) VALUES (?,?,?,?,?)",
                (at, actor, action, subject, _dumps(details or {})),
            )

    def audit_entries(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM audit ORDER BY seq DESC LIMIT ?", (limit,)
            ).fetchall()
        return [
            {**dict(r), "details": json.loads(r["details"])} for r in rows
        ]

    # ----------------------------------------------------------------- samples
    def ingest_sample(
        self,
        service: str,
        bucket_start: int,
        kind: str,
        value: int,
        *,
        source: str,
        received_at: int,
    ) -> dict[str, Any]:
        """Insert or correct a sample.

        Returns ``{"changed": bool, "revision": int, "reason": str}``.  Replaying
        the same value is a no-op; any other value replaces the sample and bumps
        the revision, so corrections are traceable and idempotent.
        """
        with self._tx() as c:
            row = c.execute(
                "SELECT value, revision FROM samples WHERE service=? AND bucket_start=? AND kind=?",
                (service, bucket_start, kind),
            ).fetchone()
            # Revisions are monotonic per (bucket, kind) across the live table
            # AND history, so a re-report after a deletion cannot reuse a
            # revision that history already holds.
            max_rev = c.execute(
                "SELECT COALESCE(MAX(revision), 0) AS m FROM sample_history"
                " WHERE service=? AND bucket_start=? AND kind=?",
                (service, bucket_start, kind),
            ).fetchone()["m"]
            if row is None:
                revision = int(max_rev) + 1
                c.execute(
                    "INSERT INTO samples(service,bucket_start,kind,value,revision,source,received_at)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (service, bucket_start, kind, value, revision, source, received_at),
                )
                c.execute(
                    "INSERT INTO sample_history(service,bucket_start,kind,revision,value,source,received_at)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (service, bucket_start, kind, revision, value, source, received_at),
                )
                return {"changed": True, "revision": revision, "reason": "created"}
            if int(row["value"]) == value:
                return {"changed": False, "revision": int(row["revision"]), "reason": "replay"}
            revision = int(row["revision"]) + 1
            c.execute(
                "UPDATE samples SET value=?, revision=?, source=?, received_at=?"
                " WHERE service=? AND bucket_start=? AND kind=?",
                (value, revision, source, received_at, service, bucket_start, kind),
            )
            c.execute(
                "INSERT INTO sample_history(service,bucket_start,kind,revision,value,source,received_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (service, bucket_start, kind, revision, value, source, received_at),
            )
            return {"changed": True, "revision": revision, "reason": "corrected"}

    def samples_between(
        self, service: str, start: int, end: int
    ) -> dict[tuple[int, str], dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT bucket_start, kind, value, revision, received_at FROM samples"
                " WHERE service=? AND bucket_start>=? AND bucket_start<?",
                (service, start, end),
            ).fetchall()
        return {(int(r["bucket_start"]), r["kind"]): dict(r) for r in rows}

    def delete_sample(self, service: str, bucket_start: int, kind: str) -> bool:
        """Remove a sample (operational backfill/repair tooling).

        The deletion is recorded in ``sample_history`` as revision 0 with a
        timestamp so as-of replays can still see what was once there.
        """
        with self._tx() as c:
            row = c.execute(
                "SELECT value, revision FROM samples WHERE service=? AND bucket_start=? AND kind=?",
                (service, bucket_start, kind),
            ).fetchone()
            if row is None:
                return False
            now = int(self._clock())
            c.execute(
                "DELETE FROM samples WHERE service=? AND bucket_start=? AND kind=?",
                (service, bucket_start, kind),
            )
            c.execute(
                "INSERT INTO sample_history(service,bucket_start,kind,revision,value,source,received_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (service, bucket_start, kind, int(row["revision"]) + 1, -1, "removed", now),
            )
            return True

    def sample_history(self, service: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sample_history WHERE service=? ORDER BY bucket_start, kind, revision",
                (service,),
            ).fetchall()
        return [dict(r) for r in rows]

    def sample_history_between(
        self, service: str, start: int, end: int, as_of: int
    ) -> dict[tuple[int, str], dict[str, Any]]:
        """Latest revision per (bucket, kind) received by ``as_of``."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT bucket_start, kind, value, revision, received_at FROM sample_history h"
                " WHERE service=? AND bucket_start>=? AND bucket_start<? AND received_at<=?"
                " AND revision=(SELECT MAX(h2.revision) FROM sample_history h2"
                "   WHERE h2.service=h.service AND h2.bucket_start=h.bucket_start"
                "     AND h2.kind=h.kind AND h2.received_at<=?)",
                (service, start, end, as_of, as_of),
            ).fetchall()
        return {(int(r["bucket_start"]), r["kind"]): dict(r) for r in rows}

    # ---------------------------------------------------------------- releases
    def create_release(
        self,
        *,
        service: str,
        version: str,
        lane: str,
        incident_id: Optional[str],
        actor: str,
        created_at: int,
    ) -> dict[str, Any]:
        release_id = _new_id("rel")
        with self._tx() as c:
            c.execute(
                "INSERT INTO releases(id,service,version,lane,incident_id,actor,created_at,status)"
                " VALUES (?,?,?,?,?,?,?,?)",
                (release_id, service, version, lane, incident_id, actor, created_at, "created"),
            )
            c.execute(
                "INSERT INTO audit(at,actor,action,subject,details) VALUES (?,?,?,?,?)",
                (
                    created_at,
                    actor,
                    "release.created",
                    release_id,
                    _dumps({"service": service, "version": version, "lane": lane, "incident_id": incident_id}),
                ),
            )
        return self.get_release(release_id)

    def get_release(self, release_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM releases WHERE id=?", (release_id,)
            ).fetchone()
        if row is None:
            raise NotFoundError("release_not_found", f"release {release_id} does not exist")
        return dict(row)

    def set_release_status(self, release_id: str, status: str, decision_id: Optional[str] = None) -> None:
        with self._tx() as c:
            c.execute(
                "UPDATE releases SET status=?, latest_decision_id=COALESCE(?, latest_decision_id) WHERE id=?",
                (status, decision_id, release_id),
            )

    # --------------------------------------------------------------- decisions
    def add_decision(self, **fields: Any) -> dict[str, Any]:
        decision_id = _new_id("dec")
        with self._tx() as c:
            c.execute(
                "INSERT INTO decisions(id,release_id,lane,status,evaluated_at,valid_until,retry_at,"
                " policy,reason,budget_json,fingerprint,superseded)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,0)",
                (
                    decision_id,
                    fields["release_id"],
                    fields["lane"],
                    fields["status"],
                    fields["evaluated_at"],
                    fields.get("valid_until", 0),
                    fields.get("retry_at"),
                    fields["policy"],
                    fields["reason"],
                    _dumps(fields["budget"]),
                    fields["fingerprint"],
                ),
            )
            c.execute(
                "UPDATE releases SET status=?, latest_decision_id=? WHERE id=?",
                (fields["status"], decision_id, fields["release_id"]),
            )
        return self.get_decision(decision_id)

    def get_decision(self, decision_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM decisions WHERE id=?", (decision_id,)).fetchone()
        if row is None:
            raise NotFoundError("decision_not_found", f"decision {decision_id} does not exist")
        out = dict(row)
        out["budget"] = json.loads(out.pop("budget_json"))
        out["superseded"] = bool(out["superseded"])
        return out

    def latest_decision(self, release_id: str, *, include_superseded: bool = False) -> Optional[dict[str, Any]]:
        query = "SELECT id FROM decisions WHERE release_id=?"
        if not include_superseded:
            query += " AND superseded=0"
        query += " ORDER BY evaluated_at DESC, rowid DESC LIMIT 1"
        with self._lock:
            row = self._conn.execute(query, (release_id,)).fetchone()
        return None if row is None else self.get_decision(row["id"])

    def supersede_decisions(self, release_id: str) -> int:
        with self._tx() as c:
            cur = c.execute("UPDATE decisions SET superseded=1 WHERE release_id=? AND superseded=0", (release_id,))
            return cur.rowcount

    # ------------------------------------------------------------------- tasks
    def create_task(
        self,
        *,
        release_id: str,
        decision_id: str,
        service: str,
        version: str,
        lane: str,
        created_at: int,
        detail: Any = None,
    ) -> dict[str, Any]:
        task_id = _new_id("task")
        with self._tx() as c:
            c.execute(
                "INSERT INTO tasks(id,release_id,decision_id,service,version,lane,state,created_at,updated_at,detail)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (task_id, release_id, decision_id, service, version, lane, "queued", created_at, created_at, _dumps(detail or {})),
            )
            c.execute(
                "INSERT INTO audit(at,actor,action,subject,details) VALUES (?,?,?,?,?)",
                (created_at, "executor", "task.queued", task_id, _dumps({"release_id": release_id, "lane": lane})),
            )
        return self.get_task(task_id)

    def get_task(self, task_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            raise NotFoundError("task_not_found", f"task {task_id} does not exist")
        out = dict(row)
        out["detail"] = json.loads(out["detail"])
        return out

    def set_task_state(self, task_id: str, state: str, at: int, detail: Any = None) -> None:
        with self._tx() as c:
            row = c.execute("SELECT detail FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFoundError("task_not_found", f"task {task_id} does not exist")
            merged = json.loads(row["detail"])
            if detail:
                merged.update(detail)
            c.execute(
                "UPDATE tasks SET state=?, updated_at=?, detail=? WHERE id=?",
                (state, at, _dumps(merged), task_id),
            )

    def tasks_for_release(self, release_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE release_id=? ORDER BY created_at, rowid", (release_id,)
            ).fetchall()
        return [{**dict(r), "detail": json.loads(r["detail"])} for r in rows]

    # ---------------------------------------------------------------- receipts
    def record_receipt(
        self,
        *,
        receipt_id: str,
        task_id: str,
        release_id: str,
        state: str,
        payload: Any,
        received_at: int,
    ) -> dict[str, Any]:
        """Store a receipt exactly once.

        A retried receipt (same id, at-least-once delivery) is accepted as a
        duplicate: it does not mutate the task or the release again and returns
        ``duplicate=True`` with the original receipt.  A different payload under
        the same id is rejected as a conflict.
        """
        payload_json = _dumps(payload)
        with self._tx() as c:
            existing = c.execute(
                "SELECT * FROM receipts WHERE receipt_id=?", (receipt_id,)
            ).fetchone()
            if existing is not None:
                if existing["payload_json"] != payload_json or existing["task_id"] != task_id:
                    raise ConflictError(
                        "receipt_conflict",
                        "receipt id reused with a different payload",
                        receipt_id=receipt_id,
                    )
                return {
                    "receipt": dict(existing),
                    "duplicate": True,
                    "task_state": self._task_state_locked(c, task_id),
                }
            task = c.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if task is None:
                raise NotFoundError("task_not_found", f"task {task_id} does not exist")
            if task["release_id"] != release_id:
                raise ConflictError("receipt_release_mismatch", "receipt release does not match task")
            c.execute(
                "INSERT INTO receipts(receipt_id,task_id,release_id,state,payload_json,received_at,duplicate)"
                " VALUES (?,?,?,?,?,?,0)",
                (receipt_id, task_id, release_id, state, payload_json, received_at),
            )
            new_state = {"delivered": "delivered", "failed": "failed", "reconciled": "delivered"}.get(state, "receipted")
            c.execute("UPDATE tasks SET state=?, updated_at=? WHERE id=?", (new_state, received_at, task_id))
            c.execute(
                "INSERT INTO audit(at,actor,action,subject,details) VALUES (?,?,?,?,?)",
                (received_at, "executor", "receipt.applied", receipt_id, _dumps({"task_id": task_id, "state": state})),
            )
            return {
                "receipt": {
                    "receipt_id": receipt_id,
                    "task_id": task_id,
                    "release_id": release_id,
                    "state": state,
                    "payload_json": payload_json,
                    "received_at": received_at,
                    "duplicate": 0,
                },
                "duplicate": False,
                "task_state": new_state,
            }

    def _task_state_locked(self, conn: sqlite3.Connection, task_id: str) -> str:
        row = conn.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()
        return None if row is None else row["state"]

    def receipts_for_task(self, task_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM receipts WHERE task_id=? ORDER BY received_at, rowid", (task_id,)
            ).fetchall()
        return [{**dict(r), "payload": json.loads(r["payload_json"])} for r in rows]

    def counts(self) -> dict[str, int]:
        with self._lock:
            out = {}
            for table in ("samples", "releases", "decisions", "tasks", "receipts"):
                out[table] = self._conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()["n"]
        return out
