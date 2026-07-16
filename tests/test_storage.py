from datetime import datetime, timedelta, timezone

from job_funnel.models import Job
from job_funnel.storage import SQLiteStore

UTC = timezone.utc


def sample_job(*, title: str = "Engineer") -> Job:
    return Job(
        source="example",
        external_id="job-1",
        title=title,
        company="Example Co",
        url="https://example.invalid/jobs/1",
    )


def test_upsert_deduplicates_by_source_and_external_id(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")

    first = store.upsert_job(sample_job())
    second = store.upsert_job(sample_job(title="Senior Engineer"))

    assert first.created is True
    assert second.created is False
    assert first.job_id == second.job_id
    assert store.count_jobs() == 1
    assert store.list_jobs()[0].title == "Senior Engineer"
    assert store.pending_outbox_count() == 2


def test_outbox_is_durable_across_store_instances(tmp_path) -> None:
    path = tmp_path / "jobs.db"
    first_store = SQLiteStore(path)
    upsert = first_store.upsert_job(sample_job())
    first_store.close()

    second_store = SQLiteStore(path)
    events = second_store.list_pending_outbox()

    assert len(events) == 1
    assert events[0].job_id == upsert.job_id


def test_queue_idempotency_key_and_stale_lease_recovery(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")
    now = datetime(2026, 1, 1, tzinfo=UTC)
    queue_id = store.enqueue("export", {"batch": 1}, idempotency_key="export:1", now=now)

    assert store.enqueue(
        "export", {"batch": 1}, idempotency_key="export:1", now=now
    ) == queue_id
    assert store.count_queue_items() == 1

    leased = store.lease_next("worker-a", now=now, lease_for=timedelta(seconds=30))
    assert leased is not None
    assert store.lease_next("worker-b", now=now, lease_for=timedelta(seconds=30)) is None

    recovered = store.lease_next(
        "worker-b", now=now + timedelta(seconds=31), lease_for=timedelta(seconds=30)
    )
    assert recovered is not None
    assert recovered.id == leased.id
    assert recovered.leased_by == "worker-b"
    assert recovered.attempts == 2


def test_queue_retry_uses_backoff_without_sleep(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")
    now = datetime(2026, 1, 1, tzinfo=UTC)
    store.enqueue("export", {}, idempotency_key="export:retry", now=now)
    item = store.lease_next("worker", now=now, lease_for=timedelta(seconds=10))
    assert item is not None

    store.retry(
        item.id,
        worker_id=item.leased_by,
        lease_token=item.lease_token,
        now=now,
        delay=timedelta(seconds=5),
        error="offline",
    )

    assert store.lease_next("worker", now=now + timedelta(seconds=4)) is None
    assert store.lease_next("worker", now=now + timedelta(seconds=5)) is not None
