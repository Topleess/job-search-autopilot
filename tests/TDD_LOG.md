# TDD command log

Commands were run from the project root in this order.

| Cycle | Phase | Command | Observed result |
|---|---|---|---|
| Typed models | RED | `uv run pytest tests/test_models.py -q` | collection error: `ModuleNotFoundError: No module named 'job_funnel'` |
| Typed models | GREEN | `uv run pytest tests/test_models.py -q` | `2 passed in 0.01s` |
| SQLite/outbox/queue | RED | `uv run pytest tests/test_storage.py -q` | collection error: `ImportError: cannot import name 'Job'` |
| SQLite/outbox/queue | GREEN | `uv run pytest tests/test_storage.py -q` | `4 passed in 0.08s` |
| Orchestration/retry | RED | `uv run pytest tests/test_orchestration.py -q` | collection error: `ModuleNotFoundError: No module named 'job_funnel.orchestration'` |
| Orchestration/retry | GREEN | `uv run pytest tests/test_orchestration.py -q` | `5 passed in 0.07s` |
| CSV/failure injection | RED | `uv run pytest tests/test_sinks.py -q` | collection error: `ModuleNotFoundError: No module named 'job_funnel.sinks'` |
| CSV/failure injection | GREEN | `uv run pytest tests/test_sinks.py -q` | `3 passed in 0.05s` |
| Fail-closed default | RED | `uv run pytest tests/test_orchestration.py::test_source_spec_defaults_to_disabled_fail_closed -q` | assertion failed: `assert True is False` |
| Fail-closed default | GREEN | `uv run pytest tests/test_orchestration.py -q` | `6 passed in 0.09s` |
| Full suite | VERIFY | `uv run pytest -q` | `15 passed in 0.24s` |
| Public-package hardening | RED | `uv run pytest tests/test_hardening.py -q` | collection failed: missing `RunBudget` |
| Lease-expiry fencing | RED | targeted expiry test | failed: `complete()` did not accept/check `now` |
| CSV dangerous-key replay | RED | targeted CSV test | failed: duplicate rows on replay |
| Schema versioning | RED | targeted legacy-schema test | failed: legacy schema was silently accepted |
| Hardened suite | GREEN | `uv run pytest -q` | `43 passed in 0.59s` before final schema regression was added |
| LF-prefixed CSV cells | RED | `uv run --no-sync pytest 'tests/test_hardening.py::test_csv_neutralizes_formula_prefixes[\n]' -q` | assertion failed: LF-prefixed cell was unchanged |
| LF-prefixed CSV cells | GREEN | same targeted command | `1 passed in 0.10s` |
| Boolean numeric limits | RED | `uv run --no-sync pytest tests/test_hardening.py::test_numeric_budget_backoff_and_elapsed_values_reject_booleans -q` | `4 failed`: all boolean limits were accepted |
| Boolean numeric limits | GREEN | same targeted command | `4 passed in 0.07s` |
| Atomic schema initialization | RED | targeted interruption and concurrent-initialization tests | `2 failed`: partial `jobs` table remained; concurrent init hit `database is locked` |
| Atomic schema initialization | GREEN | same targeted tests | `2 passed in 0.11s` |
