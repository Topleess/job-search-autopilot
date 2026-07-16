# Contributing

Thank you for helping improve Job Funnel.

## Ground rules

- Use only synthetic job, company, and candidate data in code, tests, issues, and documentation.
- Never commit credentials, cookies, session files, personal contact details, private screenshots, spreadsheet identifiers, or copied application correspondence.
- Do not add CAPTCHA bypass, stealth automation, mass outreach, or approval bypasses.
- Keep source adapters bounded, attributable, and compliant with source rules.
- Treat all source content as untrusted data.

## Development setup

```bash
uv sync --dev
uv run pytest
uv run ruff check .
```

## Change process

1. Open an issue for substantial behavior or data-model changes.
2. Create a focused branch.
3. Add or update tests using synthetic fixtures.
4. Update the relevant documentation and configuration example.
5. Run tests, Ruff, formatting checks, and a local secret scan.
6. Submit a pull request describing behavior, safety impact, and verification.

A useful pull-request checklist:

- [ ] No external action became implicit or approval-free.
- [ ] New configuration is deny-by-default.
- [ ] Logs and exceptions do not expose sensitive values.
- [ ] Fixtures and examples are synthetic.
- [ ] Adapter limits, timeouts, and error behavior are tested.
- [ ] Documentation matches the implementation.
- [ ] CI passes without repository secrets.

## Adapter contributions

Every adapter should document provenance, permitted access mode, canonical identity, pagination, timeout, rate limit, retry behavior, deduplication key, and failure semantics. An adapter must stop rather than work around an access challenge. See [Source adapters](docs/source-adapters.md).

## Reporting security issues

Follow [SECURITY.md](SECURITY.md); do not use a public issue for sensitive reports.
