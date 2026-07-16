# Source callable contract

This package includes no concrete source adapters. A `SourceSpec` wraps a zero-argument callable returning an iterable of validated `Job` objects.

- `enabled` defaults to `False`.
- `name` must be a canonical source identifier and every yielded `Job.source` must equal it exactly.
- `max_attempts` is 1–10. Retries occur only when fetching fails before any record is yielded. A partially consumed stream is not replayed because the API has no resume token.
- `backoff_seconds` is nonnegative and capped; exponential waiting is injectable for tests.
- `max_records` and `max_seconds` bound iteration at cooperative boundaries.
- `RunBudget` additionally caps records, elapsed time, and source specs per invocation.
- Results report `fetched`, `accepted`, `created`, `updated`, and `duplicates`, plus bounded error categories.

The callable itself must implement all I/O-specific limits: connect/read timeouts, response-size and page caps, request/rate budgets, permission/terms checks, and authentication/access-challenge handling. The synchronous core cannot stop a callable blocked inside `fetch()` or `next()`.

Returned error codes include `source_fetch_error`, `source_stream_error`, `source_identity_mismatch`, `invalid_job`, source/run record-budget exhaustion, and source/run time-budget exhaustion. Raw exception strings are not returned.
