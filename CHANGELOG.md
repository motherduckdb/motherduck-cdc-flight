# Changelog

Each release of `motherduck-pg-cdc-flight` on PyPI, newest first. A release's version is
`pyproject.toml`'s, and its tag is `v<version>` ([DEVELOPING.md](DEVELOPING.md#releasing)).

## 0.1.0 (unreleased)

The first PyPI release: the package as on `main`, with the PostgreSQL CDC Flights (preflight,
ingest, apply, backfill, compact), the action Flights and their API
([docs/actions-api.md](docs/actions-api.md)), the read replica (standby) source mode and the
operations database (`cdc_ops`).
