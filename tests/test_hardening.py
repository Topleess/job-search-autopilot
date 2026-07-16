from __future__ import annotations

import csv
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest

from job_funnel.models import Job, OutboxEvent
from job_funnel.orchestration import RunBudget, SourceSpec, run_sources
from job_funnel.sinks import CsvSink, deliver_outbox
from job_funnel.storage import IdempotencyConflict, LeaseConflict, SQLiteStore

UTC = timezone.utc
NOW = datetime(2026, 1, 1, tzinfo=UTC)


def job(**changes: object) -> Job:
    values = {
        "source": "example",
        "external_id": "one",
        "title": "Engineer",
        "company": "Example",
        "url": "https://example.invalid/one",
    }
    values.update(changes)
    return Job(**values)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"source": ""}, "source"),
        ({"external_id": " "}, "external_id"),
        ({"title": "x" * 501}, "title"),
        ({"url": "file:///etc/passwd"}, "url"),
        ({"url": "https://" + "user:pass" + "@example.invalid/x"}, "credentials"),
        ({"metadata": {"x": "y" * 16_385}}, "metadata"),
        ({"metadata": {"x": object()}}, "JSON"),
    ],
)
def test_job_rejects_invalid_or_unbounded_input(changes, message) -> None:
    with pytest.raises((TypeError, ValueError), match=message):
        job(**changes)


def test_source_identity_and_record_budget_are_enforced(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    mismatched = SourceSpec("expected", lambda: [job(source="other")], enabled=True)
    too_many = SourceSpec(
        "example", lambda: [job(external_id=str(i)) for i in range(3)], enabled=True, max_records=2
    )

    mismatch_result, bounded_result = run_sources([mismatched, too_many], store)

    assert mismatch_result.status == "failed"
    assert mismatch_result.error == "source_identity_mismatch"
    assert bounded_result.status == "partial"
    assert bounded_result.error == "source_record_budget_exceeded"
    assert bounded_result.fetched == 2
    assert store.count_jobs() == 2


def test_run_budget_stops_later_sources(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    sources = [
        SourceSpec("example", lambda: [job(external_id="1")], enabled=True),
        SourceSpec("example", lambda: [job(external_id="2")], enabled=True),
    ]
    results = run_sources(sources, store, budget=RunBudget(max_records=1, max_seconds=60))
    assert results[0].status == "success"
    assert results[1].status == "skipped"
    assert results[1].error == "run_record_budget_exceeded"


@pytest.mark.parametrize(
    "factory",
    [
        lambda: RunBudget(max_sources=True),
        lambda: RunBudget(max_seconds=True),
        lambda: SourceSpec("example", lambda: [], backoff_seconds=True),
        lambda: SourceSpec("example", lambda: [], max_seconds=True),
    ],
)
def test_numeric_budget_backoff_and_elapsed_values_reject_booleans(factory) -> None:
    with pytest.raises(TypeError):
        factory()


def test_concurrent_job_upsert_is_atomic_and_update_emits_event(tmp_path) -> None:
    path = tmp_path / "db.sqlite"
    SQLiteStore(path).close()
    gate = threading.Barrier(8)

    def insert() -> int:
        with SQLiteStore(path) as store:
            gate.wait()
            return store.upsert_job(job()).job_id

    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(lambda _: insert(), range(8)))
    assert len(set(ids)) == 1
    with SQLiteStore(path) as store:
        assert store.count_jobs() == 1
        assert store.pending_outbox_count() == 1
        result = store.upsert_job(job(title="Principal Engineer"))
        assert result.updated is True
        assert store.pending_outbox_count() == 2
        duplicate = store.upsert_job(job(title="Principal Engineer"))
        assert duplicate.duplicate is True
        assert store.pending_outbox_count() == 2


def test_enqueue_detects_payload_conflict_and_scopes_key_by_kind(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    first = store.enqueue("export", {"batch": 1}, idempotency_key="same", now=NOW)
    assert store.enqueue("export", {"batch": 1}, idempotency_key="same", now=NOW) == first
    with pytest.raises(IdempotencyConflict):
        store.enqueue("export", {"batch": 2}, idempotency_key="same", now=NOW)
    assert store.enqueue("notify", {"batch": 2}, idempotency_key="same", now=NOW) != first


def test_atomic_queue_claim_and_lease_fencing(tmp_path) -> None:
    path = tmp_path / "db.sqlite"
    with SQLiteStore(path) as store:
        store.enqueue("export", {}, idempotency_key="one", now=NOW)
    gate = threading.Barrier(2)

    def claim(worker: str):
        with SQLiteStore(path) as store:
            gate.wait()
            return store.lease_next(worker, now=NOW, lease_for=timedelta(seconds=1))

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, ["a", "b"]))
    assert sum(item is not None for item in claims) == 1
    old = next(item for item in claims if item is not None)
    with SQLiteStore(path) as store:
        new = store.lease_next("new", now=NOW + timedelta(seconds=2))
        assert new is not None
        with pytest.raises(LeaseConflict):
            store.complete(old.id, worker_id=old.leased_by, lease_token=old.lease_token)
        store.complete(
            new.id, worker_id="new", lease_token=new.lease_token,
            now=NOW + timedelta(seconds=2),
        )


def test_expired_queue_and_outbox_owners_cannot_transition(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.enqueue("export", {}, idempotency_key="one", now=NOW)
    item = store.lease_next("old", now=NOW, lease_for=timedelta(seconds=1))
    assert item is not None
    with pytest.raises(LeaseConflict):
        store.complete(
            item.id,
            worker_id="old",
            lease_token=item.lease_token,
            now=NOW + timedelta(seconds=2),
        )
    store.upsert_job(job(), now=NOW)
    event = store.claim_outbox("old", now=NOW, lease_for=timedelta(seconds=1))[0]
    with pytest.raises(LeaseConflict):
        store.mark_outbox_delivered(
            event.id,
            worker_id="old",
            lease_token=event.lease_token,
            now=NOW + timedelta(seconds=2),
        )


def test_queue_validation_and_dead_letter(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    with pytest.raises(ValueError):
        store.enqueue("x", {}, idempotency_key="x", max_attempts=0)
    store.enqueue("x", {}, idempotency_key="x", max_attempts=1, now=NOW)
    with pytest.raises(ValueError):
        store.lease_next("w", now=NOW, lease_for=timedelta())
    item = store.lease_next("w", now=NOW)
    assert item is not None
    with pytest.raises(ValueError):
        store.retry(item.id, worker_id="w", lease_token=item.lease_token, delay=timedelta(seconds=-1))
    state = store.retry(
        item.id, worker_id="w", lease_token=item.lease_token, error="no", now=NOW
    )
    assert state == "failed"
    assert store.lease_next("w", now=NOW + timedelta(days=1)) is None
    assert store.queue_state(item.id) == "failed"


def test_outbox_claim_is_atomic_and_stale_claim_is_fenced(tmp_path) -> None:
    path = tmp_path / "db.sqlite"
    with SQLiteStore(path) as store:
        store.upsert_job(job(), now=NOW)
    gate = threading.Barrier(2)

    def claim(worker: str):
        with SQLiteStore(path) as store:
            gate.wait()
            return store.claim_outbox(worker, now=NOW, lease_for=timedelta(seconds=1), limit=1)

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, ["a", "b"]))
    assert sorted(map(len, claims)) == [0, 1]
    old = next(events[0] for events in claims if events)
    with SQLiteStore(path) as store:
        new = store.claim_outbox("new", now=NOW + timedelta(seconds=2), limit=1)[0]
        with pytest.raises(LeaseConflict):
            store.mark_outbox_delivered(old.id, worker_id=old.leased_by, lease_token=old.lease_token)
        store.mark_outbox_delivered(
            new.id, worker_id="new", lease_token=new.lease_token,
            now=NOW + timedelta(seconds=2),
        )


def test_delivery_ack_failure_is_reported_and_event_remains_retryable(tmp_path, monkeypatch) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.upsert_job(job(), now=NOW)
    published: list[int] = []

    class Sink:
        def publish(self, event) -> None:
            published.append(event.id)

    monkeypatch.setattr(store, "mark_outbox_delivered", lambda *a, **kw: (_ for _ in ()).throw(sqlite3.OperationalError()))
    result = deliver_outbox(store, Sink(), worker_id="worker", now=NOW, lease_for=timedelta(seconds=1))
    assert result.delivered == 0
    assert result.failed == 1
    assert result.errors == ("ack_failed",)
    assert published == [1]
    assert store.pending_outbox_count() == 1


@pytest.mark.parametrize("prefix", ["=", "+", "-", "@", "\t", "\r", "\n"])
def test_csv_neutralizes_formula_prefixes(tmp_path, prefix) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.upsert_job(job(title=prefix + "cmd"), now=NOW)
    path = tmp_path / "jobs.csv"
    deliver_outbox(store, CsvSink(path), worker_id="worker", now=NOW)
    with path.open(newline="", encoding="utf-8") as handle:
        row = next(csv.DictReader(handle))
    assert row["title"] == "'" + prefix + "cmd"


def test_csv_concurrent_replay_produces_one_valid_row(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.upsert_job(job())
    event = store.list_pending_outbox()[0]
    path = tmp_path / "jobs.csv"
    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(lambda _: CsvSink(path).publish(event), range(50)))
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 1


def test_csv_failed_replace_preserves_previous_snapshot(tmp_path, monkeypatch) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.upsert_job(job())
    event = store.list_pending_outbox()[0]
    path = tmp_path / "jobs.csv"
    sink = CsvSink(path)
    sink.publish(event)
    before = path.read_bytes()
    store.upsert_job(job(title="changed"))
    update = store.list_pending_outbox()[1]
    monkeypatch.setattr(os, "replace", lambda *args: (_ for _ in ()).throw(OSError("crash")))
    with pytest.raises(OSError):
        sink.publish(update)
    assert path.read_bytes() == before
    assert not list(tmp_path.glob(".jobs.csv.*.tmp"))


def test_source_time_budget_and_update_counts_are_exact(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.upsert_job(job(title="old"))
    times = iter([0.0, 0.0, 0.0, 0.0, 0.2])
    timed = run_sources(
        [SourceSpec("example", lambda: [job()], enabled=True, max_seconds=0.1)],
        store,
        clock=lambda: next(times),
    )[0]
    assert timed.status == "failed"
    assert timed.error == "source_time_budget_exceeded"

    updated = run_sources(
        [SourceSpec("example", lambda: [job()], enabled=True)], store
    )[0]
    assert (updated.fetched, updated.accepted, updated.created, updated.updated, updated.duplicates) == (
        1, 1, 0, 1, 0
    )


def test_queue_schema_rejects_unknown_state(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    item_id = store.enqueue("x", {}, idempotency_key="x", now=NOW)
    with pytest.raises(sqlite3.IntegrityError):
        store._db.execute("UPDATE queue SET state='corrupt' WHERE id=?", (item_id,))


def test_schema_version_is_explicit_and_legacy_schema_is_rejected(tmp_path) -> None:
    current = SQLiteStore(tmp_path / "current.sqlite")
    assert current._db.execute("PRAGMA user_version").fetchone()[0] == 2
    current.close()

    legacy_path = tmp_path / "legacy.sqlite"
    legacy = sqlite3.connect(legacy_path)
    legacy.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)")
    legacy.commit()
    legacy.close()
    with pytest.raises(RuntimeError, match="legacy"):
        SQLiteStore(legacy_path)


def test_interrupted_initial_schema_creation_rolls_back_everything(tmp_path, monkeypatch) -> None:
    path = tmp_path / "interrupted.sqlite"
    original_connect = sqlite3.connect

    def interrupted_connect(*args, **kwargs):
        connection = original_connect(*args, **kwargs)

        def deny_outbox(action, first, second, database, trigger):
            if action == sqlite3.SQLITE_CREATE_TABLE and first == "outbox":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(deny_outbox)
        return connection

    monkeypatch.setattr(sqlite3, "connect", interrupted_connect)
    with pytest.raises(sqlite3.DatabaseError):
        SQLiteStore(path)
    monkeypatch.setattr(sqlite3, "connect", original_connect)

    with sqlite3.connect(path) as connection:
        tables = connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('jobs', 'outbox', 'queue')"
        ).fetchall()
        version = connection.execute("PRAGMA user_version").fetchone()[0]
    assert tables == []
    assert version == 0


def test_concurrent_initial_schema_creation_is_safe_under_repeated_stress(tmp_path) -> None:
    paths = [tmp_path / f"concurrent-{round_number}.sqlite" for round_number in range(10)]

    with ThreadPoolExecutor(max_workers=8) as pool:
        for path in paths:
            gate = threading.Barrier(8)

            def initialize(_: int) -> int:
                gate.wait()
                with SQLiteStore(path) as store:
                    return int(store._db.execute("PRAGMA user_version").fetchone()[0])

            versions = list(pool.map(initialize, range(8)))
            assert versions == [2] * 8

    for path in paths:
        with sqlite3.connect(path) as connection:
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name IN ('jobs', 'outbox', 'queue')"
                )
            }
        assert tables == {"jobs", "outbox", "queue"}


def test_csv_replayed_dangerous_identity_is_idempotent_and_all_cells_are_safe(tmp_path) -> None:
    path = tmp_path / "jobs.csv"
    sink = CsvSink(path)
    event = OutboxEvent(
        1,
        1,
        "job.created.v1",
        {
            "source": "@source",
            "external_id": "+id",
            "title": "=title",
            "company": "-company",
            "url": "@url",
            "location": "=location",
        },
    )
    sink.publish(event)
    sink.publish(event)
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 1
    assert all(rows[0][field].startswith("'") for field in CsvSink.fieldnames[1:])


def test_csv_update_replaces_job_and_malformed_snapshot_fails_closed(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "db.sqlite")
    store.upsert_job(job(title="old"))
    store.upsert_job(job(title="new"))
    sink = CsvSink(tmp_path / "jobs.csv")
    for event in store.list_pending_outbox():
        sink.publish(event)
    with sink.path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 1
    assert rows[0]["title"] == "new"

    before = b"wrong,header\nvalue,row\n"
    sink.path.write_bytes(before)
    with pytest.raises(ValueError, match="header"):
        sink.publish(OutboxEvent(99, 1, "job.updated.v1", {"source": "example"}))
    assert sink.path.read_bytes() == before
