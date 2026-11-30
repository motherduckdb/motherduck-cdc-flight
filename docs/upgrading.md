# Upgrading

## Upgrading to a new release

Each source's Flights are pinned to one release of `motherduck-pg-cdc-flight` (the `package` in its
source file). To move a source to a new release:

1. **Read what changed:** the release's section in [CHANGELOG.md](../CHANGELOG.md), and the sections
   below for any step a release needs before or after it.
2. **Check out the release tag**, which carries the deploy scripts for that release:
   `git fetch origin --tags && git switch --detach vX.Y.Z`.
3. **Pin the release** in the source file: `package = "X.Y.Z"`.
4. **Plan, then apply** ([flights.md](flights.md#deploy-a-sources-flights)):
   `deploy_flights.py <source>.toml` prints the change for each Flight and a digest; then
   `deploy_flights.py <source>.toml --apply --expect <digest>`. The deploy refuses a release PyPI doesn't
   serve, reads every Flight back, and records each Flight's release, so a feature that needs every
   Flight updated is active once the apply finishes.
5. **Redeploy the operations Dive** if the release changed it, after the Flights
   ([dive.md](dive.md)).
6. **Check the next scheduled run:** its log shows `+ motherduck-pg-cdc-flight==X.Y.Z` and
   `version_check ok version=X.Y.Z`, and the Dive shows the source healthy.

**Rolling back** is the same steps with the earlier release, within the limits below: stores only gain
tables and columns, so earlier code keeps working except where a section says otherwise.

## Notes for specific releases

Steps that a store or a source created by an earlier version needs before or after an upgrade.

### Upgrading to the delete-source cleanup version

`deploy_flights.py` now refuses `[flights.delete-source] max_runtime_sec` below 300, the room
the Flight needs for its lease wait and the `cdc_ops` cleanup before its audit row. A deploy
file that sets less fails its next plan: raise it (or remove it for the default, 600).

### Upgrading to the run logs version

The deploy file's `[logs]` ([operations.md](operations.md#run-logs)) is on by default, and it
is baked into every Flight's stub. So the first `deploy_flights.py` plan after this upgrade
shows `update: source_code` for **every** Flight of the source, even with no `[logs]`
section in the file. Add `[logs] enabled = false` to keep a source's logs off. Rolling
back to an earlier release removes the setting from the stubs: the `run_logs` rows stay
until you delete them.

### Upgrading a store, and rolling back

The current code upgrades a store created by earlier code as it runs, add-only. It creates
the compaction tables, adds `log_partitions.bytes` and `tables.pin_state`, and marks every
table that already has a table pin `pinned`. The first compaction then drops only the sealed
days at or below the lowest pin.

**Ingest can't be rolled back to a version from before the compaction tables once the new
code has run.** Earlier ingest inserts into `log_partitions` positionally and fails on the added
`bytes` column. Recover by rolling forward. Apply, backfill and preflight from before it still run
on an upgraded store.

### Upgrading to the delete-source version

The delete-source version adds columns to the change log's `source` table (`lifecycle`,
`created_*`, `deleted_*`).
- **Update ingest first,** so its own initialize adds them.
- **If apply or backfill is updated first,** their initialize adds `lifecycle` instead. That
  ALTER can conflict once with a concurrent ingest transaction. It's retried once; the apply
  run may then fail, and the next run is fine.

### Upgrading to the canonical float-key fold

Releases before it folded a float key's `-0` and `0` as two keys: a transaction that deleted `0`
and inserted `-0` (or the reverse) left the mirror row deleted. The fix doesn't repair rows already
lost that way: a float-key table that hit it needs a resync.

### Upgrading to the catalog checks

A column added, or a partition attached, before the release that checks it isn't caught: the first
read after the upgrade adopts what it finds. If such DDL filled existing rows, use the "Resync"
action on the table.
