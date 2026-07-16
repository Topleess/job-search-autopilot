import csv

from job_funnel.models import Job
from job_funnel.sinks import CsvSink, deliver_outbox
from job_funnel.storage import SQLiteStore


def seeded_store(tmp_path) -> SQLiteStore:
    store = SQLiteStore(tmp_path / "jobs.db")
    store.upsert_job(
        Job(
            source="example",
            external_id="job-1",
            title="Engineer",
            company="Example Co",
            url="https://example.invalid/jobs/1",
        )
    )
    return store


def test_unavailable_sink_keeps_outbox_for_retry(tmp_path) -> None:
    store = seeded_store(tmp_path)

    class UnavailableSink:
        def publish(self, event) -> None:
            raise ConnectionError("sink offline")

    result = deliver_outbox(store, UnavailableSink())

    assert result.delivered == 0
    assert result.failed == 1
    assert result.errors == ("publish_failed",)
    assert store.pending_outbox_count() == 1


def test_csv_sink_exports_and_acknowledges_outbox(tmp_path) -> None:
    store = seeded_store(tmp_path)
    path = tmp_path / "jobs.csv"

    result = deliver_outbox(store, CsvSink(path))

    assert result.delivered == 1
    assert result.failed == 0
    assert store.pending_outbox_count() == 0
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows == [
        {
            "event_id": "1",
            "source": "example",
            "external_id": "job-1",
            "title": "Engineer",
            "company": "Example Co",
            "url": "https://example.invalid/jobs/1",
            "location": "",
        }
    ]


def test_csv_sink_deduplicates_replayed_event(tmp_path) -> None:
    store = seeded_store(tmp_path)
    event = store.list_pending_outbox()[0]
    sink = CsvSink(tmp_path / "jobs.csv")

    sink.publish(event)
    sink.publish(event)

    with (tmp_path / "jobs.csv").open(newline="", encoding="utf-8") as handle:
        assert len(list(csv.DictReader(handle))) == 1
