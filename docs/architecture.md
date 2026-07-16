# Architecture

## Implemented data flow

```text
callable SourceSpec.fetch
        │ untrusted Job objects
        ▼
validation + exact source identity + record/time budgets
        ▼
SQLite jobs ──same transaction──▶ versioned outbox
        │                              │ atomic leased claim
        │                              ▼
        └── fenced work queue       idempotent Sink
                                       │
                                       └── CsvSink atomic current snapshot
```

SQLite is authoritative. Job writes and their `job.created.v1` / `job.updated.v1` events commit together. The natural key is `(source, external_id)`; there is no fallback fingerprint. True no-op upserts emit no event.

Queue claims use `BEGIN IMMEDIATE` plus a conditional update. Queue and outbox leases carry a random token and worker owner; every terminal/retry/ack transition repeats both values and fails if exactly one row is not changed. Expired leases may be recovered. Queue attempts are capped and dead-lettered to terminal `failed` state.

Outbox delivery is at least once, not exactly once or at most once. Publish and database acknowledgement cannot form one transaction. Sinks therefore must deduplicate on event ID. A failed acknowledgement remains leased until expiry and is reported as `ack_failed`.

`CsvSink` serializes writers with an advisory lock, reads and validates the existing snapshot, keeps only the newest event for each source/external ID, writes and fsyncs a same-directory temporary file, atomically replaces the snapshot, and fsyncs the directory. It neutralizes formula-leading cells.

## Limits

`run_sources` bounds source count, accepted record iteration, and elapsed time checked at cooperative boundaries. `Job` bounds materialized values. The synchronous API cannot preempt a blocking adapter; adapter code must set its own I/O, page, response-size, and rate limits.

## Non-components

No configuration loader, concrete adapter, network client, fingerprinting, scoring, drafting, review queue, approval gate, external action, or retention engine is included.
