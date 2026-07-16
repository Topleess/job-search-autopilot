from __future__ import annotations

import csv
import fcntl
import os
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol

from .models import OutboxEvent
from .storage import SQLiteStore


class Sink(Protocol):
    """A sink must use ``event.id`` as its idempotency key."""

    def publish(self, event: OutboxEvent) -> None: ...


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    delivered: int
    failed: int
    errors: tuple[str, ...] = ()


def _safe_cell(value: object) -> str:
    text = "" if value is None else str(value)
    if text.startswith(("=", "+", "-", "@", "\t", "\r", "\n")):
        return "'" + text
    return text


class CsvSink:
    """Locked, atomic current-job CSV snapshot with event-ID idempotency."""

    fieldnames = (
        "event_id", "source", "external_id", "title", "company", "url", "location"
    )

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock_path = self.path.with_name(f".{self.path.name}.lock")

    def publish(self, event: OutboxEvent) -> None:
        with self.lock_path.open("a+b") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            rows = self._read_snapshot()
            key = (_safe_cell(event.payload["source"]), _safe_cell(event.payload["external_id"]))
            existing = rows.get(key)
            if existing is not None and int(existing["event_id"]) >= event.id:
                return
            payload = event.payload
            rows[key] = {
                "event_id": str(event.id),
                "source": _safe_cell(payload["source"]),
                "external_id": _safe_cell(payload["external_id"]),
                "title": _safe_cell(payload["title"]),
                "company": _safe_cell(payload["company"]),
                "url": _safe_cell(payload["url"]),
                "location": _safe_cell(payload.get("location")),
            }
            self._replace_snapshot(rows.values())

    def _read_snapshot(self) -> dict[tuple[str, str], dict[str, str]]:
        if not self.path.exists() or self.path.stat().st_size == 0:
            return {}
        with self.path.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != self.fieldnames:
                raise ValueError("invalid CSV snapshot header")
            rows: dict[tuple[str, str], dict[str, str]] = {}
            for row in reader:
                if None in row or any(row.get(name) is None for name in self.fieldnames):
                    raise ValueError("malformed CSV snapshot row")
                try:
                    event_id = int(row["event_id"])
                except (TypeError, ValueError) as exc:
                    raise ValueError("invalid CSV snapshot event_id") from exc
                if event_id < 1:
                    raise ValueError("invalid CSV snapshot event_id")
                key = (row["source"], row["external_id"])
                if key in rows:
                    raise ValueError("duplicate job in CSV snapshot")
                rows[key] = {name: row[name] for name in self.fieldnames}
            return rows

    def _replace_snapshot(self, rows: object) -> None:
        descriptor, temporary = tempfile.mkstemp(
            dir=self.path.parent, prefix=f".{self.path.name}.", suffix=".tmp"
        )
        try:
            with os.fdopen(descriptor, "w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=self.fieldnames)
                writer.writeheader()
                writer.writerows(rows)  # type: ignore[arg-type]
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
            directory_fd = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except BaseException:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
            raise


def deliver_outbox(
    store: SQLiteStore,
    sink: Sink,
    *,
    worker_id: str | None = None,
    now: datetime | None = None,
    lease_for: timedelta = timedelta(minutes=5),
    limit: int = 100,
) -> DeliveryResult:
    """Claim and deliver a batch at least once; sinks must deduplicate by event ID."""
    owner = worker_id or f"outbox-{uuid.uuid4().hex}"
    delivered = 0
    errors: list[str] = []
    events = store.claim_outbox(owner, now=now, lease_for=lease_for, limit=limit)
    for event in events:
        try:
            sink.publish(event)
        except Exception:
            errors.append("publish_failed")
            try:
                store.release_outbox(
                    event.id,
                    worker_id=owner,
                    lease_token=event.lease_token,
                    error="publish_failed",
                    now=now,
                )
            except Exception:
                errors[-1] = "publish_and_release_failed"
            continue
        try:
            store.mark_outbox_delivered(
                event.id,
                worker_id=owner,
                lease_token=event.lease_token,
                now=now,
            )
        except Exception:
            # Publishing may have succeeded. Keep the lease until expiry so retry is at least once.
            errors.append("ack_failed")
        else:
            delivered += 1
    return DeliveryResult(delivered, len(errors), tuple(errors))
