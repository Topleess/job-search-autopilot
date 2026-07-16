# Job Funnel Core

A small, collection-only Python library for validating job records, storing them in SQLite, processing a leased work queue, and projecting an at-least-once outbox to an atomic CSV snapshot.

## Implemented scope

- `Job` validation: canonical source/external identity, absolute HTTP(S) URLs without credentials, bounded strings, and JSON-only metadata capped at 16 KiB.
- `SQLiteStore`: atomic natural-key upsert, created/updated outbox events, queue idempotency conflicts, fenced leases, retries, and terminal failed state.
- `run_sources`: disabled-by-default callable adapters, exact source-name matching, bounded records/sources/cooperative elapsed time, bounded pre-yield retries, and created/updated/duplicate counts.
- `deliver_outbox`: atomic claims and ownership-fenced acknowledgement. Delivery is **at least once**; every sink must deduplicate by outbox event ID.
- `CsvSink`: event-id-idempotent current-job snapshot, cross-process locking, temporary-file `fsync` + atomic replacement, and spreadsheet-formula neutralization.

There is no CLI, YAML loader, built-in fixture/RSS/network adapter, scoring, drafting, review queue, approval system, external action, redaction service, or retention scheduler.

## Development

Requirements: Python 3.11+ and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --dev --locked
uv run pytest
uv run ruff check .
uv build
```

`config/examples/local.yaml` is a non-executable mapping of constructor values; this package never reads it.

## Important semantics

- Jobs deduplicate only by `(source, external_id)`; no fingerprint matching exists.
- A changed job emits `job.updated.v1`; a true no-op is counted as a duplicate and emits nothing.
- Queue transitions require the worker ID and unpredictable lease token. Exhausted work enters `failed`.
- Outbox publish can succeed before acknowledgement fails, so replay is expected. `CsvSink` is suitable because it fences stale event IDs; custom sinks must provide equivalent idempotency.
- Time limits are checked before/after yielded records. A blocking adapter call cannot be preempted by this synchronous library; adapters must impose their own network/connect/read timeouts.
- The secret-scan workflow scans the checked-out tree, not all repository history.

See [Architecture](docs/architecture.md), [Data model](docs/data-model.md), [Operations](docs/operations.md), and [Security](SECURITY.md).

## License

[MIT](LICENSE)
