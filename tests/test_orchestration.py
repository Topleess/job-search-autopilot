from job_funnel.models import Job, SourceStatus
from job_funnel.orchestration import SourceSpec, run_sources
from job_funnel.storage import SQLiteStore


def job(external_id: str) -> Job:
    return Job(
        source="good",
        external_id=external_id,
        title="Engineer",
        company="Example Co",
        url=f"https://example.invalid/{external_id}",
    )


def test_sources_are_independent_when_one_raises(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")

    def broken():
        raise RuntimeError("source unavailable")

    results = run_sources(
        [SourceSpec("broken", broken, enabled=True), SourceSpec("good", lambda: [job("1")], enabled=True)],
        store,
    )

    assert [result.status for result in results] == [SourceStatus.FAILED, SourceStatus.SUCCESS]
    assert results[0].error == "source_fetch_error"
    assert store.count_jobs() == 1


def test_partial_source_keeps_items_collected_before_failure(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")

    def partial():
        yield job("1")
        raise RuntimeError("page two failed")

    result = run_sources([SourceSpec("good", partial, enabled=True)], store)[0]

    assert result.status is SourceStatus.PARTIAL
    assert result.fetched == 1
    assert result.accepted == 1
    assert store.count_jobs() == 1


def test_source_spec_defaults_to_disabled_fail_closed() -> None:
    assert SourceSpec("default", lambda: []).enabled is False


def test_disabled_source_is_skipped_fail_closed(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")
    called = False

    def source():
        nonlocal called
        called = True
        return [job("1")]

    result = run_sources([SourceSpec("disabled", source, enabled=False)], store)[0]

    assert result.status is SourceStatus.SKIPPED
    assert called is False
    assert store.count_jobs() == 0


def test_retry_backoff_is_injected_and_does_not_sleep(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")
    attempts = 0
    delays: list[float] = []

    def flaky():
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RuntimeError("temporary")
        return [job("1")]

    result = run_sources(
        [SourceSpec("good", flaky, enabled=True, max_attempts=3, backoff_seconds=2)],
        store,
        wait=delays.append,
    )[0]

    assert result.status is SourceStatus.SUCCESS
    assert attempts == 3
    assert delays == [2, 4]


def test_repeated_run_creates_no_duplicate_jobs_or_events(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "jobs.db")
    source = SourceSpec("good", lambda: [job("1")], enabled=True)

    first = run_sources([source], store)[0]
    second = run_sources([source], store)[0]

    assert first.accepted == 1
    assert second.accepted == 1
    assert second.duplicates == 1
    assert store.count_jobs() == 1
    assert store.pending_outbox_count() == 1
