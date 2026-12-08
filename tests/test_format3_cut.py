"""The format-3 cutover (dev-docs/log-format.md, format 3): automatic, per source, in place,
once every command that opens the change log runs release level FORMAT3.

- the cut: protocol_v2 at format 3 (min_reader 3, the format-3 binding, a new unit
  configuration revision, format3_from_lsn at the confirmed end) and the registered
  identity at format 3, in one fenced transaction; the writer streams format 3 after it,
  and apply reads the format-2 units before the cut and the format-3 ones after, on both
  folds, to the same mirror as a format-2-only log;
- a crash inside the cut changes nothing, and the retry cuts; a rerun after a cut (a lost
  commit response) is a no-op;
- the gate: no cut until every log reader records level 5 (or is declared not deployed);
  no cut while a durable open format-2 unit is pending (it completes in format 2 first);
  once the store says 3, a fallen-back gate never reverts it;
- an older build's reader (format 2 only) refuses the cut store;
- on PostgreSQL: a real ingest run cuts, on a day begun in format 2, and the mirror
  equals the source.
"""

import pgstream
import pytest
from test_sql_fold_e2e import FIXED, OID, TABLE, Side
from wire_spool import WireSpool as Spool

from cdc_flight.core.apply.mirror import FORMAT3
from cdc_flight.core.log import format3 as f3
from cdc_flight.core.log.ingest_backend import Backend2
from cdc_flight.core.log.ingest_common import SourceMismatch
from cdc_flight.core.ops.releases import LOG_READERS
from cdc_flight.sources.postgres.adapter import PostgresAdapter

LAYOUT = FIXED[sorted(FIXED)[0]][0]


def stamp(log, level=FORMAT3, skip=()):
    for command in LOG_READERS:
        if command in skip:
            continue
        log.execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard",
            [command, level],
        )


def protocol(log):
    return log.execute(
        "SELECT format_version,min_reader,active_revision,format3_from_lsn FROM {s}protocol_v2"
    ).fetchone()


def commit(side, lsn, cells, *, day="20261106"):
    items = [
        i
        for wire in (
            pgstream.begin(lsn, lsn, 7),
            pgstream.insert(OID, cells),
            pgstream.commit(lsn, lsn + 5, lsn),
        )
        for i in side.spool.feed(wire)
    ]
    side.log.acquire("writer")
    try:
        side.log.append(items, partition_day=day)
        checkpoint = side.log.checkpoint()
        side.log.record_keys(dict(side.catalog_keys), checkpoint, checkpoint)
    finally:
        side.log.release()


def run_cut(side, fault=None):
    """Backend2's cut under the lease, then a format-3 spool from the new recovery."""
    side.log.acquire("writer")
    try:
        backend = Backend2(side.log, adapter=PostgresAdapter())
        before = backend.recover()
        recovery = backend.cut_format3(before, fault)
    finally:
        side.log.release()
    if recovery is not before:
        side.spool = Spool(
            side.log.config,
            {OID: ("id",), 102: ("id",), 900: ("id",)},
            900,
            "marker",
            binding=recovery.binding,
            start_lsn=recovery.confirmed_end,
            unit_config=recovery.unit_config,
            clock=lambda: 0,
            protocol=3,
        )
        side.spool.feed(
            pgstream.relation(OID, "public", "items", LAYOUT["identity"], LAYOUT["columns"])
        )
    return recovery is not before


def rows(side):
    return side.con.execute(
        f"SELECT * EXCLUDE (_cdc_updated_at) FROM {side.apply.mirror}.public.items ORDER BY ALL"
    ).fetchall()


def cells(i):
    return tuple(str(i) for _ in LAYOUT["columns"])


@pytest.mark.parametrize("fold", ["sql", "python"])
def test_the_cut_is_in_place_and_apply_reads_across_it(tmp_path, fold):
    side = Side(tmp_path, "cut", fold, LAYOUT, max_commits=1, apply_options={}, protocol=2)
    plain = Side(tmp_path, "plain", fold, LAYOUT, max_commits=1, apply_options={}, protocol=2)
    try:
        for s in (side, plain):
            commit(s, 100, cells(1))
        stamp(side.log)
        revision = side.log.config.unit_config.revision
        assert run_cut(side)
        fmt, reader, active, cut = protocol(side.log)
        assert (fmt, reader, active, cut) == (3, 3, revision + 1, side.log.checkpoint())
        assert isinstance(side.log.config.text_binding, f3.Binding)
        identity = side.log.execute("SELECT binding FROM {s}source").fetchone()[0]
        assert '"format_version": 3' in identity
        for s in (side, plain):  # the same day (begun in format 2), then a new day
            commit(s, 110, cells(2))
            commit(s, 120, cells(3), day="20261107")
            assert [(r.status, r.events) for r in s.apply.run(tables=(TABLE,), run_id="r")] == [
                ("caught_up", 3)
            ]
        assert rows(side) == rows(plain)
        assert not run_cut(side)  # a rerun (a lost commit response): nothing to do
        stamp(side.log, level=FORMAT3 - 1)  # the gate falls back: the store stays 3
        assert not run_cut(side) and protocol(side.log)[0] == 3
    finally:
        side.con.close()
        plain.con.close()


class Crash(Exception):
    pass


@pytest.mark.parametrize("stage", ["cut_before_protocol", "cut_before_commit"])
def test_a_crash_inside_the_cut_changes_nothing_and_the_retry_cuts(tmp_path, stage):
    side = Side(tmp_path, "crash", "sql", LAYOUT, max_commits=1, apply_options={}, protocol=2)
    try:
        commit(side, 100, cells(1))
        stamp(side.log)
        before = protocol(side.log)

        def fault(where):
            if where == stage:
                raise Crash(where)

        with pytest.raises(Crash):
            run_cut(side, fault)
        assert protocol(side.log)[:3] == before[:3]  # format 2, the old revision
        assert side.log.config.format_version == 2  # the writer never switched
        assert side.log.execute("SELECT count(*) FROM {s}unit_configs_v2").fetchone()[0] == 1
        assert run_cut(side) and protocol(side.log)[0] == 3
    finally:
        side.con.close()


def test_no_cut_until_every_log_reader_runs_level_5(tmp_path):
    side = Side(tmp_path, "gate", "sql", LAYOUT, max_commits=1, apply_options={}, protocol=2)
    try:
        commit(side, 100, cells(1))
        assert not run_cut(side)  # nothing recorded
        stamp(side.log, skip=("epoch",))
        assert not run_cut(side)  # one log reader never ran
        stamp(side.log, level=FORMAT3 - 1)
        assert not run_cut(side)  # every reader recorded, one level below
        from cdc_flight.core.ops.releases import declare_absent

        stamp(side.log, skip=("epoch", "delete-source"))
        side.log.execute("DELETE FROM {s}releases WHERE command IN ('epoch','delete-source')")
        declare_absent(side.log.execute, "epoch", "deploy")
        declare_absent(side.log.execute, "delete-source", "deploy")
        assert run_cut(side)  # the opted-out destructive Flights are declared absent
    finally:
        side.con.close()


def test_a_durable_open_format2_unit_completes_before_the_cut(tmp_path):
    side = Side(tmp_path, "open", "sql", LAYOUT, max_commits=3, apply_options={}, protocol=2)
    try:
        # Two commits of a 3-commit unit: 4 frames, so a 3-frame chunk is durable and the
        # unit open (Side's chunks hold 3 frames).
        commit(side, 100, cells(1))
        commit(side, 110, cells(2))
        assert side.log.execute("SELECT open_unit_anchor FROM {s}source").fetchone()[0] is not None
        stamp(side.log)
        assert not run_cut(side) and protocol(side.log)[0] == 2
    finally:
        side.con.close()


def test_the_cut_itself_refuses_a_durable_open_unit(tmp_path):
    """The in-transaction check, not only the backend's: nothing changes."""
    side = Side(tmp_path, "inner", "sql", LAYOUT, max_commits=3, apply_options={}, protocol=2)
    try:
        commit(side, 100, cells(1))
        commit(side, 110, cells(2))
        before = protocol(side.log)
        side.log.acquire("writer")
        try:
            with pytest.raises(SourceMismatch, match="open unit"):
                side.log.cut_to_format3()
        finally:
            side.log.release()
        assert protocol(side.log)[:3] == before[:3] and side.log.config.format_version == 2
    finally:
        side.con.close()


def test_declaring_a_command_absent_never_overwrites_its_stamp(tmp_path):
    from cdc_flight.core.ops.releases import declare_absent

    side = Side(tmp_path, "absent", "sql", LAYOUT, max_commits=1, apply_options={}, protocol=2)
    try:
        stamp(side.log, level=FORMAT3 - 1)  # an older destructive Flight ran once
        declare_absent(side.log.execute, "epoch", "deploy")
        row = side.log.execute(
            "SELECT keyless_guard,not_deployed_by FROM {s}releases WHERE command='epoch'"
        ).fetchone()
        assert row == (FORMAT3 - 1, None)
        assert not run_cut(side)  # the gate keeps waiting for it
    finally:
        side.con.close()


def test_an_older_reader_refuses_the_cut_store(tmp_path, monkeypatch):
    side = Side(tmp_path, "old", "sql", LAYOUT, max_commits=1, apply_options={}, protocol=2)
    try:
        commit(side, 100, cells(1))
        stamp(side.log)
        assert run_cut(side)
        from cdc_flight.core.log import unit_store
        from cdc_flight.core.runtime import runtime

        # An older build reads format 2 only.
        monkeypatch.setattr(runtime, "READABLE", (2,))
        monkeypatch.setattr(unit_store, "READABLE", (2,))
        with pytest.raises(SourceMismatch):
            runtime.open_log(side.con, side.log_config)
        with pytest.raises(SourceMismatch):
            side.apply.reader.head()
    finally:
        side.con.close()


# On PostgreSQL: a real ingest run cuts ---------------------------------------------------

from test_backfill2_pg import populated2  # noqa: E402, F401 (fixture)


@pytest.mark.postgres
def test_an_ingest_run_cuts_on_a_format2_day_and_the_mirror_equals_the_source(
    stores,
    populated2,  # noqa: F811
):
    from dataclasses import replace

    from test_backfill import BigWorkload, big_rows
    from test_phase2 import assert_mirror_equals_source

    from cdc_flight.core.apply.apply2 import Apply2
    from cdc_flight.core.log.ingest import run_once

    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    workload = BigWorkload(source, seed=31, rows=big_rows(stores))
    for _ in range(3):
        workload.transaction(source.execute)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert log.config.format_version == 2  # no release level recorded: no cut
    day = log.execute("SELECT max(partition_day) FROM {s}frame_partitions_v2").fetchone()[0]
    stamp(log)
    for _ in range(3):
        workload.transaction(source.execute)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert log.config.format_version == 3 and protocol(log)[0] == 3
    # The cut landed on the day begun in format 2: it gained format 3's column.
    columns = {
        c
        for (c,) in log.execute(
            "SELECT column_name FROM duckdb_columns() WHERE schema_name=? AND table_name=?",
            [log.config.source_id, f"frames_v2_{day}"],
        ).fetchall()
    }
    assert "exclusion_hash" in columns, (day, columns)
    for _ in range(3):
        workload.transaction(source.execute)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    # A resync's backfill over the cut, then apply on the chain: the mirror equals the source.
    for _ in range(200):
        result = backfill.run_table(big, max_chunks=1)
        if result.status in ("published", "failed"):
            break
        assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert result.status == "published", result
    apply = Apply2(stores[0].con, replace(backfill.config, tables=(big,)), retention=retention())
    workload.transaction(source.execute)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    [outcome] = apply.run()
    assert outcome.status == "caught_up", outcome
    assert_mirror_equals_source(apply, source, big)
