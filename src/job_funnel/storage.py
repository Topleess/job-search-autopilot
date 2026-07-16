from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from .models import Job, OutboxEvent, QueueItem, UpsertResult

UTC = timezone.utc
MAX_QUEUE_PAYLOAD_BYTES = 65_536
MAX_ERROR_CHARS = 256
SQLITE_BUSY_TIMEOUT_MS = 10_000
WAL_RETRY_INTERVAL_SECONDS = 0.01


class IdempotencyConflict(ValueError):
    """An idempotency key was reused for different work."""


class LeaseConflict(RuntimeError):
    """The caller no longer owns the leased record."""


def _timestamp(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("datetime must be timezone-aware")
    return value.astimezone(UTC).isoformat()


def _canonical_json(value: object, *, maximum: int = MAX_QUEUE_PAYLOAD_BYTES) -> str:
    try:
        result = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("payload must contain only JSON values") from exc
    if len(result.encode("utf-8")) > maximum:
        raise ValueError(f"payload exceeds {maximum} encoded bytes")
    return result


def _bounded_error(error: str | None) -> str | None:
    return None if error is None else error[:MAX_ERROR_CHARS]


class SQLiteStore:
    """SQLite authoritative store with transactional jobs, queues, and outbox leases."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA foreign_keys = ON")
            self._db.execute(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS}")
            self._enable_wal()
            self._migrate()
        except BaseException:
            self._db.close()
            raise

    def _enable_wal(self) -> None:
        deadline = time.monotonic() + SQLITE_BUSY_TIMEOUT_MS / 1000
        while True:
            try:
                self._db.execute("PRAGMA journal_mode = WAL")
                return
            except sqlite3.OperationalError as exc:
                error_code = getattr(exc, "sqlite_errorcode", None)
                is_busy = error_code is not None and error_code & 0xFF in {
                    sqlite3.SQLITE_BUSY,
                    sqlite3.SQLITE_LOCKED,
                }
                if not is_busy or time.monotonic() >= deadline:
                    raise
                time.sleep(WAL_RETRY_INTERVAL_SECONDS)

    @contextmanager
    def _write(self) -> Iterator[None]:
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._db.rollback()
            raise
        else:
            self._db.commit()

    def _migrate(self) -> None:
        # Keep discovery and every DDL statement under one write transaction.  In
        # particular, do not use executescript here: sqlite3 commits any active
        # transaction before executing a script.
        with self._write():
            version = int(self._db.execute("PRAGMA user_version").fetchone()[0])
            if version not in {0, 2}:
                raise RuntimeError(f"unsupported database schema version: {version}")
            if version == 2:
                return
            legacy = self._db.execute(
                """SELECT name FROM sqlite_master WHERE type='table'
                AND name IN ('jobs', 'outbox', 'queue') LIMIT 1"""
            ).fetchone()
            if legacy is not None:
                raise RuntimeError(
                    "legacy unversioned schema is unsupported; export into a new database"
                )
            self._db.execute(
                """CREATE TABLE jobs (
                    id INTEGER PRIMARY KEY,
                    source TEXT NOT NULL,
                    external_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    company TEXT NOT NULL,
                    url TEXT NOT NULL,
                    location TEXT,
                    description TEXT,
                    metadata TEXT NOT NULL DEFAULT '{}',
                    UNIQUE(source, external_id)
                )"""
            )
            self._db.execute(
                """CREATE TABLE outbox (
                    id INTEGER PRIMARY KEY,
                    job_id INTEGER NOT NULL REFERENCES jobs(id),
                    event_type TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending'
                        CHECK(state IN ('pending', 'leased', 'delivered')),
                    available_at TEXT NOT NULL,
                    lease_until TEXT,
                    leased_by TEXT,
                    lease_token TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                    delivered_at TEXT,
                    last_error TEXT,
                    CHECK((state = 'leased') =
                          (lease_until IS NOT NULL AND leased_by IS NOT NULL AND lease_token IS NOT NULL))
                )"""
            )
            self._db.execute(
                """CREATE INDEX outbox_claim_idx
                    ON outbox(state, available_at, lease_until, id)"""
            )
            self._db.execute(
                """CREATE TABLE queue (
                    id INTEGER PRIMARY KEY,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending'
                        CHECK(state IN ('pending', 'leased', 'done', 'failed')),
                    available_at TEXT NOT NULL,
                    lease_until TEXT,
                    leased_by TEXT,
                    lease_token TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                    max_attempts INTEGER NOT NULL CHECK(max_attempts > 0),
                    last_error TEXT,
                    UNIQUE(kind, idempotency_key),
                    CHECK((state = 'leased') =
                          (lease_until IS NOT NULL AND leased_by IS NOT NULL AND lease_token IS NOT NULL))
                )"""
            )
            self._db.execute(
                """CREATE INDEX queue_claim_idx
                    ON queue(state, available_at, lease_until, attempts, id)"""
            )
            self._db.execute("PRAGMA user_version = 2")

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> SQLiteStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def upsert_job(self, job: Job, *, now: datetime | None = None) -> UpsertResult:
        metadata = _canonical_json(job.metadata or {}, maximum=16_384)
        payload = {
            "source": job.source,
            "external_id": job.external_id,
            "title": job.title,
            "company": job.company,
            "url": job.url,
            "location": job.location,
            "description": job.description,
            "metadata": job.metadata or {},
        }
        payload_json = _canonical_json(payload)
        current = _timestamp(now or datetime.now(UTC))
        with self._write():
            inserted = self._db.execute(
                """INSERT INTO jobs
                (source, external_id, title, company, url, location, description, metadata)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, external_id) DO NOTHING""",
                (
                    job.source,
                    job.external_id,
                    job.title,
                    job.company,
                    job.url,
                    job.location,
                    job.description,
                    metadata,
                ),
            )
            row = self._db.execute(
                "SELECT * FROM jobs WHERE source=? AND external_id=?",
                (job.source, job.external_id),
            ).fetchone()
            if row is None:  # pragma: no cover - transaction invariant
                raise RuntimeError("upsert lookup failed")
            job_id = int(row["id"])
            if inserted.rowcount == 1:
                self._insert_outbox(job_id, "job.created.v1", payload_json, current)
                return UpsertResult(job_id, True)
            incoming = (
                job.title,
                job.company,
                job.url,
                job.location,
                job.description,
                metadata,
            )
            existing = tuple(row[key] for key in (
                "title", "company", "url", "location", "description", "metadata"
            ))
            if incoming == existing:
                return UpsertResult(job_id, False, False)
            self._db.execute(
                """UPDATE jobs SET title=?, company=?, url=?, location=?, description=?, metadata=?
                WHERE id=?""",
                (*incoming, job_id),
            )
            self._insert_outbox(job_id, "job.updated.v1", payload_json, current)
            return UpsertResult(job_id, False, True)

    def _insert_outbox(self, job_id: int, event_type: str, payload: str, now: str) -> None:
        self._db.execute(
            """INSERT INTO outbox(job_id, event_type, payload, available_at)
            VALUES (?, ?, ?, ?)""",
            (job_id, event_type, payload, now),
        )

    def count_jobs(self) -> int:
        return int(self._db.execute("SELECT count(*) FROM jobs").fetchone()[0])

    def list_jobs(self) -> list[Job]:
        rows = self._db.execute("SELECT * FROM jobs ORDER BY id").fetchall()
        return [
            Job(
                source=row["source"], external_id=row["external_id"], title=row["title"],
                company=row["company"], url=row["url"], location=row["location"],
                description=row["description"], metadata=json.loads(row["metadata"]),
            )
            for row in rows
        ]

    def pending_outbox_count(self) -> int:
        return int(self._db.execute(
            "SELECT count(*) FROM outbox WHERE state != 'delivered'"
        ).fetchone()[0])

    def list_pending_outbox(self) -> list[OutboxEvent]:
        rows = self._db.execute(
            """SELECT id, job_id, event_type, payload FROM outbox
            WHERE state='pending' ORDER BY id"""
        ).fetchall()
        return [
            OutboxEvent(int(row["id"]), int(row["job_id"]), row["event_type"],
                        json.loads(row["payload"]))
            for row in rows
        ]

    def claim_outbox(
        self,
        worker_id: str,
        *,
        now: datetime | None = None,
        lease_for: timedelta = timedelta(minutes=5),
        limit: int = 100,
    ) -> list[OutboxEvent]:
        self._validate_lease(worker_id, lease_for)
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        current = now or datetime.now(UTC)
        current_text = _timestamp(current)
        until = _timestamp(current + lease_for)
        events: list[OutboxEvent] = []
        with self._write():
            self._db.execute(
                """UPDATE outbox SET state='pending', lease_until=NULL, leased_by=NULL,
                lease_token=NULL WHERE state='leased' AND lease_until <= ?""",
                (current_text,),
            )
            rows = self._db.execute(
                """SELECT id FROM outbox WHERE state='pending' AND available_at <= ?
                ORDER BY id LIMIT ?""",
                (current_text, limit),
            ).fetchall()
            for selected in rows:
                token = uuid.uuid4().hex
                row = self._db.execute(
                    """UPDATE outbox SET state='leased', leased_by=?, lease_token=?,
                    lease_until=?, attempts=attempts+1 WHERE id=? AND state='pending'
                    RETURNING id, job_id, event_type, payload, leased_by, lease_token, attempts""",
                    (worker_id, token, until, int(selected["id"])),
                ).fetchone()
                if row is not None:
                    events.append(OutboxEvent(
                        int(row["id"]), int(row["job_id"]), row["event_type"],
                        json.loads(row["payload"]), row["leased_by"], row["lease_token"],
                        int(row["attempts"]),
                    ))
        return events

    def mark_outbox_delivered(
        self,
        event_id: int,
        *,
        worker_id: str,
        lease_token: str,
        now: datetime | None = None,
    ) -> None:
        current = _timestamp(now or datetime.now(UTC))
        with self._write():
            changed = self._db.execute(
                """UPDATE outbox SET state='delivered', delivered_at=?, lease_until=NULL,
                leased_by=NULL, lease_token=NULL WHERE id=? AND state='leased'
                AND leased_by=? AND lease_token=? AND lease_until > ?""",
                (current, event_id, worker_id, lease_token, current),
            ).rowcount
            if changed != 1:
                raise LeaseConflict("outbox lease is missing or no longer owned")

    def release_outbox(
        self, event_id: int, *, worker_id: str, lease_token: str, error: str | None = None,
        now: datetime | None = None,
    ) -> None:
        current = _timestamp(now or datetime.now(UTC))
        with self._write():
            changed = self._db.execute(
                """UPDATE outbox SET state='pending', lease_until=NULL, leased_by=NULL,
                lease_token=NULL, last_error=? WHERE id=? AND state='leased'
                AND leased_by=? AND lease_token=? AND lease_until > ?""",
                (_bounded_error(error), event_id, worker_id, lease_token, current),
            ).rowcount
            if changed != 1:
                raise LeaseConflict("outbox lease is missing or no longer owned")

    def enqueue(
        self,
        kind: str,
        payload: dict[str, Any],
        *,
        idempotency_key: str,
        now: datetime | None = None,
        max_attempts: int = 3,
    ) -> int:
        for value, name in ((kind, "kind"), (idempotency_key, "idempotency_key")):
            if not isinstance(value, str) or not value or value != value.strip() or len(value) > 256:
                raise ValueError(f"{name} must be non-empty canonical text up to 256 characters")
        if not isinstance(max_attempts, int) or isinstance(max_attempts, bool) or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        payload_json = _canonical_json(payload)
        available = _timestamp(now or datetime.now(UTC))
        with self._write():
            self._db.execute(
                """INSERT INTO queue(kind, payload, idempotency_key, available_at, max_attempts)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT(kind, idempotency_key) DO NOTHING""",
                (kind, payload_json, idempotency_key, available, max_attempts),
            )
            row = self._db.execute(
                "SELECT id, payload, max_attempts FROM queue WHERE kind=? AND idempotency_key=?",
                (kind, idempotency_key),
            ).fetchone()
            if row is None:  # pragma: no cover - transaction invariant
                raise RuntimeError("enqueue lookup failed")
            if row["payload"] != payload_json or int(row["max_attempts"]) != max_attempts:
                raise IdempotencyConflict("idempotency key conflicts with existing work")
            return int(row["id"])

    def count_queue_items(self) -> int:
        return int(self._db.execute("SELECT count(*) FROM queue").fetchone()[0])

    @staticmethod
    def _validate_lease(worker_id: str, lease_for: timedelta) -> None:
        if not isinstance(worker_id, str) or not worker_id or worker_id != worker_id.strip():
            raise ValueError("worker_id must be non-empty canonical text")
        if lease_for <= timedelta():
            raise ValueError("lease_for must be positive")

    def lease_next(
        self,
        worker_id: str,
        *,
        now: datetime | None = None,
        lease_for: timedelta = timedelta(minutes=5),
    ) -> QueueItem | None:
        self._validate_lease(worker_id, lease_for)
        current = now or datetime.now(UTC)
        current_text = _timestamp(current)
        lease_until = _timestamp(current + lease_for)
        with self._write():
            self._db.execute(
                """UPDATE queue SET state='failed', lease_until=NULL, leased_by=NULL,
                lease_token=NULL WHERE state='leased' AND lease_until <= ?
                AND attempts >= max_attempts""",
                (current_text,),
            )
            row = self._db.execute(
                """SELECT id FROM queue WHERE attempts < max_attempts AND available_at <= ?
                AND (state='pending' OR (state='leased' AND lease_until <= ?))
                ORDER BY id LIMIT 1""",
                (current_text, current_text),
            ).fetchone()
            if row is None:
                return None
            token = uuid.uuid4().hex
            leased = self._db.execute(
                """UPDATE queue SET state='leased', leased_by=?, lease_token=?, lease_until=?,
                attempts=attempts+1 WHERE id=? AND attempts < max_attempts
                AND (state='pending' OR (state='leased' AND lease_until <= ?))
                RETURNING *""",
                (worker_id, token, lease_until, int(row["id"]), current_text),
            ).fetchone()
            if leased is None:  # pragma: no cover - BEGIN IMMEDIATE invariant
                return None
            return QueueItem(
                int(leased["id"]), leased["kind"], json.loads(leased["payload"]),
                leased["idempotency_key"], leased["leased_by"], int(leased["attempts"]),
                leased["lease_token"], int(leased["max_attempts"]),
            )

    def retry(
        self,
        item_id: int,
        *,
        worker_id: str,
        lease_token: str,
        now: datetime | None = None,
        delay: timedelta = timedelta(),
        error: str | None = None,
    ) -> str:
        if delay < timedelta():
            raise ValueError("delay must be non-negative")
        current = now or datetime.now(UTC)
        with self._write():
            row = self._db.execute(
                """SELECT attempts, max_attempts FROM queue WHERE id=? AND state='leased'
                AND leased_by=? AND lease_token=? AND lease_until > ?""",
                (item_id, worker_id, lease_token, _timestamp(current)),
            ).fetchone()
            if row is None:
                raise LeaseConflict("queue lease is missing or no longer owned")
            state = "failed" if int(row["attempts"]) >= int(row["max_attempts"]) else "pending"
            self._db.execute(
                """UPDATE queue SET state=?, available_at=?, lease_until=NULL, leased_by=NULL,
                lease_token=NULL, last_error=? WHERE id=?""",
                (state, _timestamp(current + delay), _bounded_error(error), item_id),
            )
            return state

    def complete(
        self, item_id: int, *, worker_id: str, lease_token: str,
        now: datetime | None = None,
    ) -> None:
        current = _timestamp(now or datetime.now(UTC))
        with self._write():
            changed = self._db.execute(
                """UPDATE queue SET state='done', lease_until=NULL, leased_by=NULL,
                lease_token=NULL WHERE id=? AND state='leased' AND leased_by=? AND lease_token=?
                AND lease_until > ?""",
                (item_id, worker_id, lease_token, current),
            ).rowcount
            if changed != 1:
                raise LeaseConflict("queue lease is missing or no longer owned")

    def queue_state(self, item_id: int) -> str:
        row = self._db.execute("SELECT state FROM queue WHERE id=?", (item_id,)).fetchone()
        if row is None:
            raise KeyError(item_id)
        return str(row["state"])
