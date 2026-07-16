from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from .models import Job, SourceRunResult, SourceStatus
from .storage import SQLiteStore

_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")


@dataclass(frozen=True, slots=True)
class RunBudget:
    max_records: int = 1_000
    max_seconds: float = 300.0
    max_sources: int = 100

    def __post_init__(self) -> None:
        if not isinstance(self.max_records, int) or isinstance(self.max_records, bool):
            raise TypeError("max_records must be an integer")
        if not 1 <= self.max_records <= 1_000_000:
            raise ValueError("max_records must be between 1 and 1000000")
        if isinstance(self.max_seconds, bool):
            raise TypeError("max_seconds must be numeric")
        if not 0 < self.max_seconds <= 86_400:
            raise ValueError("max_seconds must be between 0 and 86400")
        if not isinstance(self.max_sources, int) or isinstance(self.max_sources, bool):
            raise TypeError("max_sources must be an integer")
        if not 1 <= self.max_sources <= 10_000:
            raise ValueError("max_sources must be between 1 and 10000")


@dataclass(frozen=True, slots=True)
class SourceSpec:
    name: str
    fetch: Callable[[], Iterable[Job]]
    enabled: bool = False
    max_attempts: int = 1
    backoff_seconds: float = 1.0
    max_records: int = 100
    max_seconds: float = 30.0

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _NAME_RE.fullmatch(self.name):
            raise ValueError("name must be a canonical source identifier")
        if not callable(self.fetch):
            raise TypeError("fetch must be callable")
        if not isinstance(self.max_attempts, int) or isinstance(self.max_attempts, bool):
            raise TypeError("max_attempts must be an integer")
        if not 1 <= self.max_attempts <= 10:
            raise ValueError("max_attempts must be between 1 and 10")
        if isinstance(self.backoff_seconds, bool):
            raise TypeError("backoff_seconds must be numeric")
        if not 0 <= self.backoff_seconds <= 3_600:
            raise ValueError("backoff_seconds must be between 0 and 3600")
        if not isinstance(self.max_records, int) or isinstance(self.max_records, bool):
            raise TypeError("max_records must be an integer")
        if not 1 <= self.max_records <= 1_000_000:
            raise ValueError("max_records must be between 1 and 1000000")
        if isinstance(self.max_seconds, bool):
            raise TypeError("max_seconds must be numeric")
        if not 0 < self.max_seconds <= 86_400:
            raise ValueError("max_seconds must be between 0 and 86400")


def run_sources(
    sources: Iterable[SourceSpec],
    store: SQLiteStore,
    *,
    wait: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    budget: RunBudget | None = None,
) -> list[SourceRunResult]:
    """Collect independently with bounded records/sources and cooperative time limits."""
    limits = budget or RunBudget()
    started = clock()
    used_records = 0
    results: list[SourceRunResult] = []
    iterator = iter(sources)
    for _ in range(limits.max_sources):
        try:
            source = next(iterator)
        except StopIteration:
            break
        if clock() - started >= limits.max_seconds:
            results.append(SourceRunResult(
                source.name, SourceStatus.SKIPPED, error="run_time_budget_exceeded"
            ))
            break
        if used_records >= limits.max_records:
            results.append(SourceRunResult(
                source.name, SourceStatus.SKIPPED, error="run_record_budget_exceeded"
            ))
            break
        result = _run_source(
            source,
            store,
            wait,
            clock,
            min(source.max_records, limits.max_records - used_records),
            min(source.max_seconds, max(0.0, limits.max_seconds - (clock() - started))),
        )
        results.append(result)
        used_records += result.fetched
    return results


def _result(
    source: SourceSpec,
    status: SourceStatus,
    fetched: int,
    accepted: int,
    created: int,
    updated: int,
    duplicates: int,
    error: str | None = None,
) -> SourceRunResult:
    return SourceRunResult(
        source.name, status, fetched, accepted, error, created, updated, duplicates
    )


def _run_source(
    source: SourceSpec,
    store: SQLiteStore,
    wait: Callable[[float], None],
    clock: Callable[[], float],
    record_limit: int,
    seconds_limit: float,
) -> SourceRunResult:
    if not source.enabled:
        return SourceRunResult(source.name, SourceStatus.SKIPPED)

    for attempt in range(1, source.max_attempts + 1):
        fetched = accepted = created = updated = duplicates = 0
        started = clock()
        try:
            stream = iter(source.fetch())
            while True:
                if clock() - started >= seconds_limit:
                    return _result(
                        source, SourceStatus.PARTIAL if accepted else SourceStatus.FAILED,
                        fetched, accepted, created, updated, duplicates,
                        "source_time_budget_exceeded",
                    )
                if fetched >= record_limit:
                    try:
                        next(stream)
                    except StopIteration:
                        return _result(
                            source, SourceStatus.SUCCESS, fetched, accepted,
                            created, updated, duplicates,
                        )
                    return _result(
                        source, SourceStatus.PARTIAL, fetched, accepted,
                        created, updated, duplicates, "source_record_budget_exceeded",
                    )
                try:
                    item = next(stream)
                except StopIteration:
                    return _result(
                        source, SourceStatus.SUCCESS, fetched, accepted,
                        created, updated, duplicates,
                    )
                fetched += 1
                if not isinstance(item, Job):
                    return _result(
                        source, SourceStatus.PARTIAL if accepted else SourceStatus.FAILED,
                        fetched, accepted, created, updated, duplicates, "invalid_job",
                    )
                if item.source != source.name:
                    return _result(
                        source, SourceStatus.PARTIAL if accepted else SourceStatus.FAILED,
                        fetched, accepted, created, updated, duplicates,
                        "source_identity_mismatch",
                    )
                outcome = store.upsert_job(item)
                accepted += 1
                created += int(outcome.created)
                updated += int(outcome.updated)
                duplicates += int(outcome.duplicate)
        except Exception:
            # A partially consumed stream is not replayed because adapters have no resume token.
            if fetched:
                return _result(
                    source, SourceStatus.PARTIAL, fetched, accepted,
                    created, updated, duplicates, "source_stream_error",
                )
            if attempt == source.max_attempts:
                return SourceRunResult(
                    source.name, SourceStatus.FAILED, error="source_fetch_error"
                )
            wait(source.backoff_seconds * (2 ** (attempt - 1)))
    raise AssertionError("unreachable")
