# Data Model

## `Job`

| Field | Constraint |
|---|---|
| `source` | required canonical identifier, pattern `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}` |
| `external_id` | required canonical text, at most 256 characters |
| `title` | required nonblank text, at most 500 characters |
| `company` | required nonblank text, at most 500 characters |
| `url` | absolute HTTP(S), no embedded credentials, at most 2048 characters |
| `location` | optional, at most 500 characters |
| `description` | optional, at most 50,000 characters |
| `metadata` | optional JSON object, finite JSON values only, at most 16,384 encoded bytes |

SQLite uses `(source, external_id)` as the only deduplication key. No content fingerprint or ambiguous-match review exists.

## Upsert outcomes and events

`UpsertResult` distinguishes `created`, `updated`, and `duplicate` (true no-op). Created and updated rows emit `job.created.v1` and `job.updated.v1`, respectively, in the same transaction. Event payloads contain the current projected Job fields.

## Queue

Queue states are constrained to `pending`, `leased`, `done`, and `failed`. Identity is unique by `(kind, idempotency_key)`. Reuse with a different canonical payload or `max_attempts` raises `IdempotencyConflict`; the same key may be used independently by another kind.

A claim increments `attempts` and supplies `leased_by` and `lease_token`. Completion and retry require both. A retry at the maximum attempt enters terminal `failed`; expired exhausted leases are also failed during recovery.

## Outbox

Outbox states are `pending`, `leased`, and `delivered`. A claim carries worker/token fencing and an expiry. Publish is followed by a fenced acknowledgement, so delivery remains at least once across crashes.

Schema version is `PRAGMA user_version = 2`. This initial package creates version 2 databases and rejects unknown nonzero versions; it does not upgrade the earlier unreleased schema.
