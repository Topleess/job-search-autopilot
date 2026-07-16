# Security Policy

## Reporting

Use the repository host's private vulnerability-reporting feature. Do not include real candidate data, credentials, cookies, private URLs, screenshots, or third-party payloads. Include the affected revision, a synthetic reproduction, impact, and required privileges.

## Implemented boundaries

External source values are untrusted. `Job` enforces bounded fields, canonical source/external IDs, HTTP(S)-only URLs without embedded credentials, and bounded JSON metadata. `SourceSpec` defaults disabled and `run_sources` rejects a job whose `source` differs from its adapter name.

SQLite uses atomic write transactions for job upsert and claims. Queue and outbox state are constrained by the schema. Lease completion/retry/acknowledgement is fenced by worker and lease token. Queue attempts are bounded and exhausted items enter `failed`.

Outbox delivery is at least once. Sink publication may succeed immediately before acknowledgement fails. Custom sinks must use the durable event ID as an idempotency key. `CsvSink` additionally uses a file lock and crash-resistant atomic snapshot replacement, rejects malformed prior snapshots, ignores stale/replayed event IDs, and prefixes formula-triggering cells with an apostrophe.

Run/source record and elapsed-time budgets are enforced between yielded records. They do not interrupt a blocking `fetch()` or iterator call; adapter implementations are responsible for request/page/response-size/rate/connect/read limits and challenge handling.

Errors returned by orchestration and outbox delivery are bounded category codes rather than raw exception text.

## Explicitly not implemented

This package has no YAML loader, built-in network collectors, authentication/CAPTCHA handling, scoring, drafting, review/approval flow, external write actions, log redactor, raw-payload store, or retention scheduler. Do not treat example configuration or this library as providing those controls.

## CI and secrets

Workflows request read-only repository permissions, disable persisted checkout credentials, and pin actions to reviewed commit SHAs. Python quality/scan tools and the build backend are exact-version constrained in project metadata/lock data. The secret scan examines the checked-out working tree; it is not a repository-history scan.

If a secret is exposed: revoke it first, remove it from files/history as appropriate, review provider activity, and run a separate history-aware scanner. `.gitignore` is hygiene, not a security boundary.
