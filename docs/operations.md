# Operations

## Install and verify

```bash
uv sync --dev --locked
uv run pytest
uv run ruff check .
uv build
```

The package is an importable library, not a CLI. It does not load `config/examples/local.yaml`.

## Runtime guidance

- Put SQLite and CSV runtime files outside the checkout with restrictive filesystem permissions.
- Give each concurrent queue/outbox worker a stable nonblank worker ID; never persist or reuse a lease token for unrelated work.
- Set finite `SourceSpec.max_records`, `SourceSpec.max_seconds`, and adapter-specific network/page/response/rate limits. The core's elapsed-time checks cannot interrupt blocking I/O.
- Treat `failed` queue records as dead letters requiring operator inspection or explicit new work with a new idempotency key.
- Treat `ack_failed` as ambiguous publication: wait for lease expiry and replay through an idempotent sink.
- Back up SQLite consistently (for example with SQLite's backup API). CSV is a rebuildable projection, not authoritative state.
- Do not edit the CSV while a publisher is active. A malformed snapshot causes publication to fail closed rather than overwrite it.

## Delivery recovery

Outbox publish failure releases the event to pending. An acknowledgement failure leaves it leased until expiry because publication may already have happened. Subsequent delivery claims recover the event and publish it again. `CsvSink` ignores an event ID that is not newer than the current job row; custom sinks need their own durable idempotency mechanism.

## Upgrade

The schema is version 2. Back up before changing versions. This release rejects unknown/nonzero old versions rather than attempting an implicit migration.

## Secret checks

The CI scanner covers the checked-out tree only. For an exposure, revoke first and use a separate history-aware scan; deleting the current file is insufficient.
