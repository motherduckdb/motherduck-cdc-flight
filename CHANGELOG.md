# Changelog

Each release of `motherduck-pg-cdc-flight` on PyPI, newest first. A release's version is
`pyproject.toml`'s, and its tag is `v<version>` ([DEVELOPING.md](DEVELOPING.md#releasing)).

## 0.1.0

The first PyPI release. An experimental release without official support.

- **PostgreSQL CDC Flights**: preflight, ingest, apply, backfill and compact, writing a durable change log
  (format 2) and typed mirror tables in MotherDuck.
- **Read replica (standby) sources** on PostgreSQL 16+, with an external heartbeat writer
  ([docs/read-replica.md](docs/read-replica.md)).
- **Action Flights and their API** ([docs/actions-api.md](docs/actions-api.md)): table-action,
  table-membership, quarantine, epoch and delete-source; owner-only, each a dry-run preview followed by a
  confirmed real run, with one result envelope.
- **Dropped and renamed columns**: an unambiguous dropped column is retired (old values kept, NULL for new
  rows) or removed, per source with a per-table override, without rebuilding the table; an ambiguous drop or
  rename holds and is answered with the "Resolve missing columns" action. A source type change under the same
  mirror type names both types and is cleared with the "Confirm type change" action.
- **Deploys record release levels**, so a feature that needs every Flight updated is active once the deploy
  finishes.
- **The operations database (`cdc_ops`)** and its Dive: every source and table, holds with their actions
  named by label, the agent guide, a 60-second refresh, and forms for the owner actions
  ([docs/dive.md](docs/dive.md)).
- **Flights install the package** from this repository at a pinned commit, or from PyPI by version.
