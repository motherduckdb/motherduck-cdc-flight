"""Delete-source (delete_source, delete_source_flight).

Real PostgreSQL (`populated`) and a local change log.
"""

import contextlib
import json
import time
import uuid
from types import SimpleNamespace

import psycopg2
import pytest
from psycopg2.extras import LogicalReplicationConnection
from test_actions_spec import enveloped
from test_backfill import drive, populated  # noqa: F401 (fixture)
from test_epoch_flight import go as epoch_go
from test_epoch_flight import previews, recover
from test_epoch_pg import confirmed
from test_explainer import branches, drift
from test_phase2 import Harness

from cdc_flight import delete_source_flight as df
from cdc_flight import membership_flight as mf
from cdc_flight.core.actions import action_flight as af
from cdc_flight.core.actions import delete_source as ds
from cdc_flight.core.apply.apply_run import ApplyRun
from cdc_flight.core.log.compact import CompactConfig, run_compaction
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.log.ingest_log import IngestLog
from cdc_flight.core.log.retention import SourceDeleted
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
from cdc_flight.core.runtime.flightlog import Run
from cdc_flight.sources.postgres import capture, capture_objects
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.epoch import begin_epoch
from cdc_flight.sources.postgres.preflight import query

LOCAL = pytest.mark.parametrize("stores", ["local"], indirect=True)
PG = pytest.mark.postgres


def owner_for(ingest):
    return df.Owner(
        ingest.source_id,
        slot=ingest.slot,
        publication=ingest.publication,
        heartbeat=ingest.heartbeat,
        database=ingest.database,
    )


def go(fixture, *, run=None, run_id=None, wait=0, **env):
    _, _, ingest, log, _ = fixture
    fresh = IngestLog(log.con, ingest)
    assert af.ensure_previews(fresh)
    fresh.initialize()
    environ = {f"CDC_{k.upper()}": v for k, v in env.items()}
    return enveloped(
        df.perform(
            fresh,
            ingest,
            af.parse(environ, df.DELETE),
            run_id=run_id or str(uuid.uuid4()),
            actor="flight:test",
            owner=owner_for(ingest),
            run=run,
            wait=wait,
            adapter=PostgresAdapter(),
        )
    )


def delete(ingest, epoch=1, **extra):
    return dict(
        action="delete-source",
        expected_epoch=str(epoch),
        confirm=f"DELETE {ingest.source_id}",
        **extra,
    )


def lifecycle(log):
    return log.execute("SELECT lifecycle,slot_name,deleted_slot_name FROM {s}source").fetchone()


def publication(source, ingest):
    return bool(
        query(source.con, "SELECT 1 FROM pg_publication WHERE pubname=%s", [ingest.publication])
    )


def heartbeat(source, ingest):
    return query(source.con, "SELECT to_regclass(%s)", [ingest.heartbeat])[0][0] is not None


def ours(log):
    log.record_created(dict(slot=True, publication=True, heartbeat=True))


# Validation (no connection) ---------------------------------------------------------------

REFUSALS = [
    (dict(ACTION="drop"), "CDC_ACTION must be one of delete-source"),
    (dict(ACTION="delete-source", CONFIRM="DELETE probe"), "CDC_EXPECTED_EPOCH is required"),
    (dict(ACTION="delete-source", EXPECTED_EPOCH="1"), "CDC_CONFIRM is required"),
    (dict(ACTION="delete-source", EXPECTED_EPOCH="x", CONFIRM="y"), "CDC_EXPECTED_EPOCH must"),
]


@pytest.mark.parametrize("env, message", REFUSALS)
def test_a_bad_input_is_refused_before_connecting(env, message, monkeypatch, capsys):
    monkeypatch.setattr(df.duckdb, "connect", lambda *a, **k: pytest.fail("connected"))
    environ = {f"CDC_{k}": v for k, v in dict(env, DRY_RUN="1").items()}
    assert df.main(df.Owner("probe"), environ, adapter=PostgresAdapter()) == 2
    out = capsys.readouterr().out
    assert message in json.loads(out.splitlines()[-1])["detail"]
    assert not drift("delete-source", out, required=["validate", "invalid"])


def test_keys_and_owner():
    keys = set(FLIGHT_CONFIG["delete-source"])
    assert keys == {
        "CDC_ACTION",
        "CDC_EXPECTED_EPOCH",
        "CDC_CONFIRM",
        "CDC_DRY_RUN",
        "CDC_PREVIEW_ID",
        "CDC_REQUEST_ID",
    }
    for bad in (dict(source_id="s", dsn_env="MOTHERDUCK_TOKEN"), dict(source_id="s", tables="x")):
        with pytest.raises((ValueError, TypeError)):
            df.Owner.from_dict(bad)


# Created objects are recorded, monotonically ---------------------------------


@LOCAL
def test_created_flags_are_monotonic_and_a_recover_marks_its_slot(stores, tmp_path):
    h = Harness(stores, tmp_path)
    flags = "SELECT created_slot,created_publication,created_heartbeat FROM {s}source"
    # Format 2 records ownership at registration: none created here, so none ours.
    assert h.log.execute(flags).fetchone() == (False, False, False)
    h.log.record_created(dict(publication=True))
    h.log.record_created({})  # a re-run that found everything present
    h.log.record_created(dict(slot=False, publication=False))  # never lowers
    assert h.log.execute(flags).fetchone() == (False, True, False)
    h.log.acquire("t")
    try:
        h.log.begin_epoch(2, 500, "slot_lost", "slot_e2", details={})
    finally:
        h.log.release()
    assert h.log.execute(flags).fetchone()[0] is True


# Delete on PostgreSQL ---------------------------------------------------------------------


@LOCAL
@PG
def test_a_pre_p5b_source_drops_nothing_and_prints_the_ddl(stores, populated):  # noqa: F811
    """Format 2 has no store from before the fence; its equivalent is a source registered
    over objects it found (created_* false at bootstrap): nothing is dropped, the DDL is printed."""
    source, _, ingest, log, _ = populated
    log.execute(
        "UPDATE {s}source SET created_slot=false,created_publication=false,"
        "created_heartbeat=false WHERE id=1"
    )
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    would = go(populated, dry_run="1", **delete(ingest))
    assert would["status"] == "would" and would["drop"] == [] and len(would["dba"]) == 3, would
    # The common fields (an empty observed: the lists stay top-level) and the literal.
    assert would["confirm"] == f"DELETE {ingest.source_id}"
    assert (would["table"], would["observed"], would["next_steps"]) == (None, {}, [])
    assert lifecycle(log)[0] is None  # read only
    done = go(populated, preview_id=would["preview_id"], **delete(ingest))
    assert done["status"] == "done" and done["lifecycle"] == "deleted" and done["dropped"] == []
    assert any("pg_drop_replication_slot" in d for d in done["dba"])
    assert lifecycle(log) == ("deleted", f"deleted:{ingest.source_id}", ingest.slot)
    assert confirmed(source, ingest.slot) is not None and publication(source, ingest)
    assert heartbeat(source, ingest)
    assert go(populated, preview_id=would["preview_id"], **delete(ingest))["status"] == "already"


@LOCAL
@PG
def test_a_created_source_drops_exactly_its_slot_publication_and_heartbeat(stores, populated):  # noqa: F811
    source, _, ingest, log, backfill = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert drive(backfill, f"{source.schema}.pairs", ingest, log).status == "published"
    mirror_rows = log.con.execute(
        f'SELECT count(*) FROM "{backfill.config.mirror_database}"."{source.schema}".pairs'
    ).fetchone()
    ours(log)
    pending = ingest.slot + "_e7"  # an interrupted recover's leftover
    try:
        query(source.con, "SELECT pg_create_logical_replication_slot(%s,'pgoutput')", [pending])
        preview = go(populated, dry_run="1", **delete(ingest))
        assert {d["name"] for d in preview["drop"]} == {
            ingest.slot,
            pending,
            ingest.publication,
            ingest.heartbeat,
        }, preview
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
        assert done["status"] == "done" and done["dba"] == [], done
        assert confirmed(source, ingest.slot) is None and confirmed(source, pending) is None
        assert not publication(source, ingest) and not heartbeat(source, ingest)
        # U6: the mirror and the log are kept.
        assert (
            log.con.execute(
                f'SELECT count(*) FROM "{backfill.config.mirror_database}"."{source.schema}".pairs'
            ).fetchone()
            == mirror_rows
        )
        assert log.execute("SELECT count(*) FROM {s}tables").fetchone()[0] > 0
    finally:
        drop_slots(source.con, [pending])  # never leak the leftover if a step fails


@LOCAL
@PG
def test_an_attached_reader_is_waiting_and_the_rerun_finishes(stores, populated, monkeypatch):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    real = ds.observe

    def active(*args, **kwargs):
        observed = real(*args, **kwargs)
        return dict(observed, slot_active=True)

    monkeypatch.setattr(ds, "observe", active)
    preview = go(populated, dry_run="1", **delete(ingest))["preview_id"]
    out = go(populated, preview_id=preview, **delete(ingest))
    assert out["status"] == "waiting" and out["lifecycle"] == "deleting", out
    assert af.EXIT["waiting"] == 0
    assert lifecycle(log)[0] == "deleting" and confirmed(source, ingest.slot) is not None
    monkeypatch.undo()
    # S4: a dry run on a deleting source is read only; the re-run needs the literal and
    # epoch but no preview, and finishes.
    dry = go(populated, dry_run="1", **delete(ingest))
    assert dry["status"] == "already" and lifecycle(log)[0] == "deleting"
    wrong = go(populated, preview_id=str(uuid.uuid4()), **dict(delete(ingest), confirm="DELETE x"))
    assert wrong["status"] == "refused" and lifecycle(log)[0] == "deleting"
    stale = go(populated, preview_id=str(uuid.uuid4()), **delete(ingest, epoch=2))
    assert stale["status"] == "refused"
    done = go(populated, preview_id=str(uuid.uuid4()), **delete(ingest))
    assert done["status"] == "done" and lifecycle(log)[0] == "deleted", done
    assert confirmed(source, ingest.slot) is None


@LOCAL
@PG
def test_an_object_in_use_at_its_drop_is_waiting_and_the_rerun_finishes(
    stores,
    populated,  # noqa: F811
    monkeypatch,
):
    """A drop that PostgreSQL refuses as in use (a reader attached between the observe and the
    drop) stops the run as waiting, keeping what it dropped; a re-run finishes."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    real = capture_objects.drop_object

    def busy(pg, item):
        if item["kind"] == "publication":
            raise psycopg2.errors.ObjectInUse(f"{item['name']} is in use")
        return real(pg, item)

    monkeypatch.setattr(capture_objects, "drop_object", busy)
    preview = go(populated, dry_run="1", **delete(ingest))["preview_id"]
    out = go(populated, preview_id=preview, **delete(ingest))
    assert out["status"] == "waiting" and out["lifecycle"] == "deleting", out
    assert lifecycle(log)[0] == "deleting" and publication(source, ingest)
    monkeypatch.undo()
    done = go(populated, preview_id=str(uuid.uuid4()), **delete(ingest))
    assert done["status"] == "done" and lifecycle(log)[0] == "deleted", done
    assert not publication(source, ingest)


def test_can_replicate_is_the_capabilitys_statement():
    """D2 step 4d: core keeps a literal copy of the frozen 0.4.0 name, so it imports no
    PostgreSQL module; the copy must stay the statement capture_objects runs."""
    from cdc_flight.core.actions import delete_source as core_delete

    assert core_delete.CAN_REPLICATE == capture_objects.CAN_REPLICATE


def test_in_use_is_only_object_in_use():
    assert capture_objects.in_use(psycopg2.errors.ObjectInUse("busy"))
    assert not capture_objects.in_use(psycopg2.errors.InsufficientPrivilege("no"))
    assert not capture_objects.in_use(RuntimeError("other"))


@LOCAL
@PG
def test_every_entry_point_refuses_a_deleting_or_deleted_source(stores, populated):  # noqa: F811
    source, _, ingest, log, backfill = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    log.execute(
        "UPDATE {s}source SET lifecycle='deleting',deleted_slot_name=slot_name,"
        "slot_name='deleted:'||? WHERE id=1",
        [ingest.source_id],
    )
    for state in ("deleting", "deleted"):
        log.execute("UPDATE {s}source SET lifecycle=? WHERE id=1", [state])
        with pytest.raises(
            SourceDeleted, match="being deleted" if state == "deleting" else "final"
        ):
            run_once(
                ingest, IngestLog(log.con, ingest), adapter=PostgresAdapter()
            )  # ingest and preflight's registered_slot
        with pytest.raises(SourceDeleted):
            IngestLog(log.con, ingest).acquire("x")  # membership, epoch
        with pytest.raises(SourceDeleted):
            begin_epoch(ingest, IngestLog(log.con, ingest), 2, "slot_lost")
        with pytest.raises(SourceDeleted, match=f"source {ingest.source_id} "):
            ApplyRun(log.con, backfill.config).run()  # apply (head), named
        with pytest.raises(SourceDeleted, match=f"source {ingest.source_id} "):
            backfill.source_position()  # backfill
        with pytest.raises(SourceDeleted):
            run_compaction(CompactConfig(ingest.source_id, database=ingest.database), log.con)
        # The epoch and membership dry runs (no lease) refuse too, and record
        # no preview; the real recover is refused before its lease.
        for extra in (dict(dry_run="1"), dict(preview_id=str(uuid.uuid4()))):
            out = epoch_go(populated, **recover(ingest, **extra))
            assert out["status"] == "refused" and f"source {ingest.source_id} " in out["detail"], (
                out
            )
        membership = mf.perform(
            IngestLog(log.con, ingest),
            None,
            lambda: pytest.fail("connected to PostgreSQL"),
            af.parse({"CDC_ACTION": "add", "CDC_TABLE": "s.t", "CDC_DRY_RUN": "1"}, mf.MEMBERSHIP),
            run_id=str(uuid.uuid4()),
            actor="flight:test",
            owner=mf.Owner(ingest.source_id, str(uuid.uuid4()), database=ingest.database),
            trigger=None,
            adapter=PostgresAdapter(),
        )
        assert membership["status"] == "refused" and "source" in membership["detail"]
        assert previews(log, ingest) == []
    # D3: a deleted source id is final for registration too.
    fresh = IngestLog(log.con, ingest)
    with pytest.raises(SourceDeleted, match="final"):
        fresh.register(("x", 1), 0, [])
    log.execute("UPDATE {s}source SET slot_name=deleted_slot_name WHERE id=1")


def create_slot(con, name, plugin="pgoutput"):
    query(con, "SELECT pg_create_logical_replication_slot(%s,%s)", [name, plugin])


def drop_slots(con, names):
    query(
        con,
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
        "WHERE slot_name=ANY(%s) AND NOT active",
        [list(names)],
    )


def attach_reader(ingest, slot):
    reader = psycopg2.connect(ingest.dsn, connection_factory=LogicalReplicationConnection)
    reader.cursor().start_replication(
        slot_name=slot,
        options={"proto_version": "1", "publication_names": ingest.publication},
    )
    return reader


def wait_active(con, slot, active=True):
    for _ in range(100):
        rows = query(con, "SELECT active FROM pg_replication_slots WHERE slot_name=%s", [slot])
        if rows and rows[0][0] == active:
            return
        time.sleep(0.05)
    raise AssertionError(f"slot {slot} never became active={active}")


@LOCAL
@PG
def test_only_this_sources_slots_are_dropped(stores, populated):  # noqa: F811
    """The "only ours" predicate. A pending slot is exactly `<slot>_e<n>`,
    pgoutput, this database and inactive; neighbours that miss any one are kept."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    base = ingest.slot
    pending, kept = base + "_e7", [base + "2", base + "_e7x", base + "_e8", base + "_e9"]
    reader = None
    try:
        for name in (pending, base + "2", base + "_e7x"):
            create_slot(source.con, name)
        create_slot(source.con, base + "_e8", "test_decoding")  # not pgoutput
        # The reader decodes, so its slot must survive PostgreSQL's decoding race with
        # concurrent DDL: a reader whose walsender hits it disconnects, the slot turns
        # droppable between the dry run and the real run, and the preview is rightly
        # refused. capture.create_slot trial-decodes and recreates the slot on the race.
        capture.create_slot(source.con, base + "_e9", publication=ingest.publication)
        reader = attach_reader(ingest, base + "_e9")  # a reader attached
        wait_active(source.con, base + "_e9")
        preview = go(populated, dry_run="1", **delete(ingest))
        assert {d["name"] for d in preview["drop"]} == {
            base,
            pending,
            ingest.publication,
            ingest.heartbeat,
        }, preview
        assert not [d for d in preview["dba"] if base + "_e" in d or base + "2" in d], preview
        wait_active(source.con, base + "_e9")  # still attached: else the refusal is right
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
        assert done["status"] == "done", done
        assert confirmed(source, base) is None and confirmed(source, pending) is None
        assert all(
            query(source.con, "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s", [n])
            for n in kept
        )
    finally:
        if reader is not None:
            reader.close()
            wait_active(source.con, base + "_e9", active=False)
        drop_slots(source.con, [pending, *kept])


@LOCAL
@PG
def test_a_same_named_slot_in_another_database_is_not_dropped(stores, populated):  # noqa: F811
    """The registered slot name, found in another database of the
    cluster, isn't this source's slot even with the created flag set. Nor is a pending
    `<slot>_e<n>` there."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    drop_slots(source.con, [ingest.slot])
    elsewhere = [ingest.slot, ingest.slot + "_e9"]
    other = psycopg2.connect(ingest.dsn, dbname="postgres")
    other.autocommit = True
    try:
        for name in elsewhere:
            create_slot(other, name)
        preview = go(populated, dry_run="1", **delete(ingest))
        slots = {d["name"] for d in preview["drop"] if d["kind"] == "slot"}
        assert not slots & set(elsewhere), preview
        assert [d for d in preview["dba"] if f"'{ingest.slot}'" in d], preview
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
        assert done["status"] == "done", done
        present = "SELECT count(*) FROM pg_replication_slots WHERE slot_name=ANY(%s)"
        assert query(other, present, [elsewhere])[0][0] == 2
    finally:
        drop_slots(other, elsewhere)
        other.close()


@LOCAL
@PG
def test_a_recovers_leftover_slot_is_left_to_the_dba(stores, populated):  # noqa: F811
    """A recover replaced the first slot but couldn't drop it (its post-commit
    drop is best effort). Delete reports it on the DBA list with its retained WAL, rather
    than leaving it unreported; the recover's own slot is dropped."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    base, new = ingest.slot, ingest.slot + "_e2"
    create_slot(source.con, new)
    try:
        log.acquire("t")
        try:
            log.begin_epoch(2, confirmed(source, new), "slot_lost", new, details={})
        finally:
            log.release()
        preview = go(populated, dry_run="1", **delete(ingest, epoch=2))
        assert {d["name"] for d in preview["drop"]} == {
            new,
            ingest.publication,
            ingest.heartbeat,
        }, preview
        assert preview["dba"] == [f"SELECT pg_drop_replication_slot('{base}');"], preview
        assert preview["retained_bytes"] is not None
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest, epoch=2))
        assert done["status"] == "done" and done["dba"] == preview["dba"], done
        assert confirmed(source, new) is None and confirmed(source, base) is not None
    finally:
        drop_slots(source.con, [new])


@LOCAL
@PG
def test_a_role_that_cant_drop_an_object_leaves_it_to_the_dba(stores, populated, monkeypatch):  # noqa: F811
    """Privileges are checked read only, in the dry run; the real run drops
    only the rest."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    real = capture_objects.query

    def not_owner(con, statement, args=None):
        if "FROM pg_publication WHERE pubname" in statement:
            return [(False,)]
        return real(con, statement, args) if args is not None else real(con, statement)

    monkeypatch.setattr(capture_objects, "query", not_owner)
    preview = go(populated, dry_run="1", **delete(ingest))
    assert [d for d in preview["dba"] if "PUBLICATION" in d], preview
    done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
    assert done["status"] == "done" and publication(source, ingest)
    assert confirmed(source, ingest.slot) is None
    query(source.con, f'DROP PUBLICATION IF EXISTS "{ingest.publication}"')


@LOCAL
@PG
def test_delete_lines_match_the_chart(stores, populated, capsys):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    capsys.readouterr()
    taken = set()

    def lines(**env):
        run = Run()
        run.step("validate", "ok", branch="ok")
        out = go(populated, run=run, **env)
        text = capsys.readouterr().out
        assert not drift("delete-source", text, required=["validate", "decide"]), text
        taken.update(branches(text))
        return out

    assert lines(**delete(ingest, epoch=3, dry_run="1"))["status"] == "refused"
    preview = lines(**delete(ingest, dry_run="1"))["preview_id"]
    assert lines(preview_id=str(uuid.uuid4()), **delete(ingest))["status"] == "refused"
    assert lines(preview_id=preview, **delete(ingest))["status"] == "done"
    assert lines(**delete(ingest, dry_run="1"))["status"] == "already"
    assert taken >= {
        ("decide", "would"),
        ("decide", "act"),
        ("outcome", "done"),
        ("decide", "already"),
    }


def test_the_failure_path_never_reads_a_tombstoned_slot(monkeypatch):
    """`observe_after_failure` skips a deleting source's slot."""
    from cdc_flight.core.log import ingest
    from cdc_flight.sources.postgres import connect

    # Ingest connects through the adapter's "plain" purpose, connect.connect (D2 step 4c): the
    # hook goes there.
    monkeypatch.setattr(connect, "connect", lambda *a, **k: pytest.fail("connected"))
    observe = {}
    ingest.observe_after_failure(None, "deleted:shop", observe, adapter=PostgresAdapter())
    assert observe == {"lifecycle": "deleting_or_deleted"}
    # The hook is live: a slot that isn't tombstoned does connect (so it fails here).
    with pytest.raises(pytest.fail.Exception, match="connected"):
        ingest.observe_after_failure(None, "shop", {}, adapter=PostgresAdapter())


def test_check_lifecycle_treats_only_a_missing_column_as_active():
    """A transient failure is raised, never read as `not being deleted`."""
    import duckdb as ddb

    from cdc_flight.core.log.retention import check_lifecycle

    class Store:
        names = ("db", "s")

        def __init__(self, error):
            self.error = error

        def execute(self, *args, **kwargs):
            raise self.error

    check_lifecycle(Store(ddb.BinderException("column lifecycle not found")))  # old store
    with pytest.raises(ddb.IOException):
        check_lifecycle(Store(ddb.IOException("network")))
    with pytest.raises(ddb.InterruptException):
        check_lifecycle(Store(ddb.InterruptException("interrupted")))


@LOCAL
def test_a_click_on_a_deleting_source_is_refused_with_its_audit_row(stores, tmp_path, monkeypatch):
    """The refusal goes through finish, so the Dive gets the audit row and reason."""
    import re

    from test_action_flight import BACKFILL_FLIGHT, COMPACT_FLIGHT

    h = Harness(stores, tmp_path)
    h.log.execute("UPDATE {s}source SET lifecycle='deleting' WHERE id=1")
    database, mirror = h.config.database, h.config.mirror_database
    files = {
        database: str(tmp_path / f"{database}.duckdb"),
        mirror: str(tmp_path / f"{mirror}.duckdb"),
    }
    for con in {id(s.con): s.con for s in stores}.values():
        con.close()
    real_connect = af.duckdb.connect

    class Con:
        def __init__(self, con):
            self.con = con

        def execute(self, statement, parameters=None):
            attach = re.fullmatch(r"ATTACH IF NOT EXISTS 'md:(\w+)' AS \"(\w+)\"", statement)
            if attach:
                statement = (
                    f"ATTACH IF NOT EXISTS '{files[attach.group(1)]}' AS \"{attach.group(2)}\""
                )
            return self.con.execute(statement, parameters or [])

        def __getattr__(self, name):
            return getattr(self.con, name)

    finished = []
    monkeypatch.setattr(
        af.duckdb,
        "connect",
        lambda address, *a, **k: Con(real_connect(files[address[3:].split("?")[0]])),
    )
    monkeypatch.setattr(
        af, "finish", lambda con, owner, inputs, out, run, **k: finished.append(out)
    )
    owner = af.Owner(
        h.config.source_id,
        BACKFILL_FLIGHT,
        COMPACT_FLIGHT,
        database=database,
        mirror_database=mirror,
    )
    env = {"CDC_ACTION": "compact-now", "CDC_DRY_RUN": "1"}
    assert af.main(owner, env) == 2
    ((out,),) = [finished]
    assert out["status"] == "refused" and "phase2 is being deleted" in out["detail"], out


@PG
def test_an_rds_replication_member_can_drop_the_slot(pg_dsn):
    """Amazon RDS gives replication through membership in rds_replication, and every
    login role's rolreplication is false: delete-source must count that membership, or
    every RDS delete leaves the slot to the DBA (found retiring the dev sources,
    2026-11-17). Only an inheriting member counts (USAGE). A server without the role reads
    false and never errors. Roles are
    created in one transaction and rolled back: nothing is left on the cluster."""
    suffix = uuid.uuid4().hex[:8]
    names = ("member", "other", "nested", "via", "noinherit")
    member, other, nested, via, noinherit = (f"cdc_t_{n}_{suffix}" for n in names)
    con = psycopg2.connect(pg_dsn)
    try:
        cur = con.cursor()

        def can(role=None):
            cur.execute("RESET ROLE" if role is None else f'SET ROLE "{role}"')
            cur.execute(capture_objects.CAN_REPLICATE)
            return cur.fetchone()[0]

        cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname=current_user")
        assert cur.fetchone()[0] and can()  # the fixture's superuser
        for role in (member, other, nested, via):
            cur.execute(f'CREATE ROLE "{role}" NOLOGIN NOREPLICATION NOSUPERUSER')
        cur.execute(f'CREATE ROLE "{noinherit}" NOLOGIN NOREPLICATION NOSUPERUSER NOINHERIT')
        cur.execute("SELECT count(*) FROM pg_roles WHERE rolname='rds_replication'")
        if cur.fetchone()[0] == 0:
            assert can(member) is False  # no rds_replication role: false, no error
            cur.execute("RESET ROLE")
            cur.execute("CREATE ROLE rds_replication NOLOGIN")
        cur.execute("RESET ROLE")
        cur.execute(f'GRANT rds_replication TO "{member}"')
        cur.execute(f'GRANT rds_replication TO "{via}"')
        cur.execute(f'GRANT "{via}" TO "{nested}"')
        cur.execute(f'GRANT rds_replication TO "{noinherit}"')
        assert can(member) is True
        assert can(nested) is True  # membership through another role counts
        assert can(other) is False
        # A NOINHERIT member holds no privileges of the role: not counted, so
        # its slot goes to the DBA rather than a drop that would fail.
        assert can(noinherit) is False
    finally:
        con.rollback()
        con.close()


# A heartbeat table shared by two sources (the default public.md_cdc_heartbeat) ----------------

OTHER = "other_src"


def share_heartbeat(source, ingest):
    """A second source in the same database: its own publication including the heartbeat
    table, and its marker row. Returns the publication's name."""
    pub = f"{ingest.publication}_other"
    query(source.con, f'CREATE PUBLICATION "{pub}" FOR TABLE {ingest.heartbeat}')
    query(source.con, f"INSERT INTO {ingest.heartbeat} (id, marker) VALUES (%s, 'x')", [OTHER])
    return pub


def other_alive(source, ingest, pub):
    rows = query(source.con, f"SELECT id FROM {ingest.heartbeat} WHERE id=%s", [OTHER])
    member = query(
        source.con,
        "SELECT 1 FROM pg_publication_rel r JOIN pg_publication p ON p.oid=r.prpubid "
        "WHERE p.pubname=%s AND r.prrelid=to_regclass(%s)",
        [pub, ingest.heartbeat],
    )
    return bool(rows) and bool(member)


@LOCAL
@PG
@pytest.mark.parametrize("created", [True, False], ids=["created", "dba"])
def test_a_shared_heartbeat_is_never_dropped_only_this_sources_rows_go(stores, populated, created):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    if created:
        ours(log)
    else:
        log.execute(
            "UPDATE {s}source SET created_slot=false,created_publication=false,"
            "created_heartbeat=false WHERE id=1"
        )
    pub = share_heartbeat(source, ingest)
    try:
        preview = go(populated, dry_run="1", **delete(ingest))
        assert not any(d.startswith("DROP TABLE") for d in preview["dba"]), preview["dba"]
        assert preview["heartbeat"] == f"would keep: in publication {pub}"
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
        assert done["status"] == "done", done
        assert heartbeat(source, ingest) and other_alive(source, ingest, pub)
        mine = query(
            source.con, f"SELECT id FROM {ingest.heartbeat} WHERE id=%s", [ingest.source_id]
        )
        if created:  # the table preflight created: this source's row is deleted here
            [item] = [d for d in done["dropped"] if d["kind"] == "heartbeat"]
            assert item["outcome"] == "kept: in use" and mine == []
        else:  # the DBA's guarded block deletes only this source's rows, and keeps the table
            [line] = [d for d in done["dba"] if d.startswith("DO $$")]
            query(source.con, line)
            assert heartbeat(source, ingest) and other_alive(source, ingest, pub)
            assert (
                query(
                    source.con, f"SELECT id FROM {ingest.heartbeat} WHERE id=%s", [ingest.source_id]
                )
                == []
            )
    finally:
        query(source.con, f'DROP PUBLICATION IF EXISTS "{pub}"')


@LOCAL
@PG
def test_the_dba_line_keeps_the_guard_when_another_source_appears_later(stores, populated):  # noqa: F811
    """Not shared at the dry run, so the DBA gets the guarded form; another source starts
    using the table before the DBA runs it: the table stays."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    log.execute("UPDATE {s}source SET created_heartbeat=false WHERE id=1")
    preview = go(populated, dry_run="1", **delete(ingest))
    [line] = [d for d in preview["dba"] if "LOCK TABLE" in d]
    assert line.startswith(
        "DO $$ DECLARE used boolean := false; "
        "BEGIN PERFORM set_config('client_min_messages', 'notice', true); "
    )
    pub = share_heartbeat(source, ingest)
    try:
        query(source.con, line)
        assert heartbeat(source, ingest) and other_alive(source, ingest, pub)
        query(source.con, f'DROP PUBLICATION "{pub}"')
        query(source.con, f"DELETE FROM {ingest.heartbeat} WHERE id=%s", [OTHER])
        query(source.con, line)  # nothing else uses it now: dropped
        assert not heartbeat(source, ingest)
        query(source.con, line)  # run again with the table gone: no error
    finally:
        query(source.con, f'DROP PUBLICATION IF EXISTS "{pub}"')


def test_the_heartbeat_dba_lines_are_one_shared_rule():
    """delete-source and setup's discard share these (one rule for a shared heartbeat)."""
    line = ds.heartbeat_dba_line(
        "public.md_cdc_heartbeat", "shop", "md_cdc_shop_pub", adapter=PostgresAdapter()
    )
    assert line.startswith(
        "DO $$ DECLARE used boolean := false; "
        "BEGIN PERFORM set_config('client_min_messages', 'notice', true); "
        "PERFORM set_config('md_cdc.heartbeat_outcome', '', false); "
        'IF to_regclass(\'"public"."md_cdc_heartbeat"\') IS NOT NULL'
    )
    assert 'LOCK TABLE "public"."md_cdc_heartbeat" IN ACCESS EXCLUSIVE MODE' in line
    assert "id IN ('shop', 'external:shop')" in line and "pubname <> 'md_cdc_shop_pub'" in line
    assert "id NOT LIKE 'backfill:%'" in line and line.endswith("END $$;")
    # After the source's own publication is gone (setup's discard), every publication counts.
    bare = ds.heartbeat_dba_line("public.md_cdc_heartbeat", "shop", adapter=PostgresAdapter())
    assert "p.pubname <> ''" in bare and "md_cdc_shop_pub" not in bare


def heartbeat_drop(source, ingest, publication=None):
    """The one shared rule, run as delete-source's own drop does."""
    item = dict(
        kind="heartbeat",
        name=ingest.heartbeat,
        source_id=ingest.source_id,
        publication=publication or ingest.publication,
    )
    return capture_objects.drop_object(source.con, item)


@LOCAL
@PG
def test_a_sole_source_with_leftover_backfill_rows_drops_its_heartbeat(stores, populated):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    query(source.con, f"INSERT INTO {ingest.heartbeat} (id, marker) VALUES ('backfill:1', 'x')")
    query(source.con, f'DROP PUBLICATION IF EXISTS "{ingest.publication}"')
    assert heartbeat_drop(source, ingest) == "dropped" and not heartbeat(source, ingest)
    assert heartbeat_drop(source, ingest) == "absent"


@LOCAL
@PG
def test_another_sources_row_without_a_publication_keeps_the_heartbeat(stores, populated):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    query(source.con, f'DROP PUBLICATION IF EXISTS "{ingest.publication}"')
    query(source.con, f"INSERT INTO {ingest.heartbeat} (id, marker) VALUES (%s, 'x')", [OTHER])
    assert heartbeat_drop(source, ingest) == "kept: in use" and heartbeat(source, ingest)
    rows = query(source.con, f"SELECT id FROM {ingest.heartbeat} ORDER BY id")
    assert rows == [(OTHER,)]  # only this source's rows went


@LOCAL
@PG
def test_a_schema_wide_publication_keeps_the_heartbeat(stores, populated):  # noqa: F811
    """pg_publication_tables expands TABLES IN SCHEMA (and FOR ALL TABLES, which this shared
    test database can't host without touching every other test's tables)."""
    source, _, ingest, log, _ = populated
    if query(source.con, "SHOW server_version_num")[0][0] < "150000":
        pytest.skip("TABLES IN SCHEMA publications need PostgreSQL 15")
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    schema = ingest.heartbeat.split(".")[0]
    pub = f"{ingest.publication}_schema"
    query(source.con, f'CREATE PUBLICATION "{pub}" FOR TABLES IN SCHEMA "{schema}"')
    try:
        assert heartbeat_drop(source, ingest) == "kept: in use" and heartbeat(source, ingest)
    finally:
        query(source.con, f'DROP PUBLICATION IF EXISTS "{pub}"')


@LOCAL
@PG
def test_a_busy_heartbeat_is_kept_after_the_lock_timeout(stores, populated, pg_dsn, monkeypatch):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    monkeypatch.setattr(capture_objects, "HEARTBEAT_LOCK_TIMEOUT", "200ms")
    holder = psycopg2.connect(pg_dsn)
    try:
        holder.cursor().execute(f"LOCK TABLE {ingest.heartbeat} IN ROW EXCLUSIVE MODE")
        assert heartbeat_drop(source, ingest) == "kept: busy" and heartbeat(source, ingest)
    finally:
        holder.rollback()
        holder.close()


@LOCAL
@PG
def test_a_busy_heartbeat_leaves_the_dba_its_statement(stores, populated, pg_dsn, monkeypatch):  # noqa: F811
    """The source is deleted either way, so a re-run is `already`: the DBA gets the statement."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    monkeypatch.setattr(capture_objects, "HEARTBEAT_LOCK_TIMEOUT", "200ms")
    preview = go(populated, dry_run="1", **delete(ingest))
    holder = psycopg2.connect(pg_dsn)
    try:
        holder.cursor().execute(f"LOCK TABLE {ingest.heartbeat} IN ROW EXCLUSIVE MODE")
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
    finally:
        holder.rollback()
        holder.close()
    assert done["status"] == "done" and heartbeat(source, ingest)
    [item] = [d for d in done["dropped"] if d["kind"] == "heartbeat"]
    assert item["outcome"] == "kept: busy"
    [line] = [d for d in done["dba"] if d.startswith("DO $$")]
    query(source.con, line)  # the DBA runs it once the table is free: dropped
    assert not heartbeat(source, ingest)


@pytest.mark.parametrize(
    "source_id, publication",
    [("shop'; DROP TABLE x; --", None), ("shop", "pub' OR 'x"), ("Shop", None)],
)
def test_the_heartbeat_statement_checks_every_name(source_id, publication):
    with pytest.raises(ValueError):
        capture_objects.heartbeat_statement("public.md_cdc_heartbeat", source_id, publication)


@LOCAL
@PG
def test_a_full_notice_list_still_reads_the_outcome(stores, populated, pg_dsn, monkeypatch):  # noqa: F811
    """psycopg2 caps notices at 50, dropping the oldest: the outcome is read from a cleared list."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    monkeypatch.setattr(capture_objects, "HEARTBEAT_LOCK_TIMEOUT", "200ms")
    for i in range(60):  # fill the connection's notice list to its cap
        query(source.con, f"DO $$ BEGIN RAISE NOTICE 'filler {i}'; END $$")
    assert len(source.con.notices) == 50
    holder = psycopg2.connect(pg_dsn)
    try:
        holder.cursor().execute(f"LOCK TABLE {ingest.heartbeat} IN ROW EXCLUSIVE MODE")
        assert heartbeat_drop(source, ingest) == "kept: busy"
    finally:
        holder.rollback()
        holder.close()


def hardened(monkeypatch):
    """delete-source's own connections with client_min_messages = warning (common hardening):
    no NOTICE reaches the client."""
    original = PostgresAdapter.connect

    def connect(self, *args, **kwargs):
        con = original(self, *args, **kwargs)
        query(con, "SET client_min_messages = warning")
        return con

    monkeypatch.setattr(PostgresAdapter, "connect", connect)


@LOCAL
@PG
def test_a_hardened_connection_reads_busy(stores, populated, pg_dsn, monkeypatch):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    hardened(monkeypatch)
    monkeypatch.setattr(capture_objects, "HEARTBEAT_LOCK_TIMEOUT", "200ms")
    preview = go(populated, dry_run="1", **delete(ingest))
    holder = psycopg2.connect(pg_dsn)
    try:
        holder.cursor().execute(f"LOCK TABLE {ingest.heartbeat} IN ROW EXCLUSIVE MODE")
        done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
    finally:
        holder.rollback()
        holder.close()
    [item] = [d for d in done["dropped"] if d["kind"] == "heartbeat"]
    assert item["outcome"] == "kept: busy" and heartbeat(source, ingest)
    assert any(d.startswith("DO $$") for d in done["dba"])


@LOCAL
@PG
def test_a_hardened_connection_still_reads_dropped(stores, populated, monkeypatch):  # noqa: F811
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    query(source.con, "SET client_min_messages = warning")
    query(source.con, f'DROP PUBLICATION IF EXISTS "{ingest.publication}"')
    assert heartbeat_drop(source, ingest) == "dropped" and not heartbeat(source, ingest)
    assert heartbeat_drop(source, ingest) == "absent"


class _NoSetting:
    """A connection whose statement runs, but whose outcome setting reads back empty."""

    def __init__(self):
        self.statements = []

    def cursor(self):
        outer = self

        class Cursor:
            description = None

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, statement, params=None):
                outer.statements.append(statement)
                self.description = (
                    [("x",)] if statement.startswith("SELECT current_setting") else None
                )

            def fetchall(self):
                return [("",)]

        return Cursor()


def test_an_empty_outcome_reads_unknown_never_absent():
    con = _NoSetting()
    item = dict(
        kind="heartbeat", name="public.md_cdc_heartbeat", source_id="shop", publication="pub"
    )
    assert capture_objects.drop_heartbeat(con, item) == "unknown"
    assert con.statements[0].startswith("DO $$") and "current_setting" in con.statements[1]


@LOCAL
@PG
def test_an_unknown_outcome_leaves_the_dba_its_statement(stores, populated, monkeypatch):  # noqa: F811
    """No outcome read back is treated like kept: busy: the source is deleted, so the DBA gets
    the guarded statement."""
    source, _, ingest, log, _ = populated
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    ours(log)
    real = PostgresAdapter.drop_capture_object

    def drop(self, session, item):
        return "unknown" if item["kind"] == "heartbeat" else real(self, session, item)

    monkeypatch.setattr(PostgresAdapter, "drop_capture_object", drop)
    preview = go(populated, dry_run="1", **delete(ingest))
    done = go(populated, preview_id=preview["preview_id"], **delete(ingest))
    [item] = [d for d in done["dropped"] if d["kind"] == "heartbeat"]
    assert item["outcome"] == "unknown"
    assert any(d.startswith("DO $$") for d in done["dba"])


def test_neither_statement_reads_pg_publication_tables():
    """pg_publication_tables calls pg_get_publication_tables per publication, which raises on
    PostgreSQL 16 when another session drops a publication mid-scan: the catalogs instead."""
    users, schema_users = capture_objects.users_predicates("public.md_cdc_heartbeat", "pub")
    statement = capture_objects.heartbeat_statement("public.md_cdc_heartbeat", "shop", "pub")
    for text in (users, schema_users, statement):
        assert "pg_publication_tables" not in text and "pg_get_publication_tables" not in text
        assert "::regclass" not in text and "::regnamespace" not in text  # no raising casts
    # PG13/14 have no pg_publication_namespace: it's only queried inside the EXECUTE (a name
    # in to_regclass's string literal is never parsed as a relation).
    assert "JOIN pg_publication_namespace" not in statement.split("EXECUTE")[0]
    assert "JOIN pg_publication_namespace" in statement.split("EXECUTE")[1]


@contextlib.contextmanager
def private_database(pg_dsn):
    """A throwaway database: DDL and publications here never reach the shared test database,
    whose other tests create replication slots (a concurrent CREATE there can wedge a new
    slot's first decode)."""
    import uuid as _uuid

    from psycopg2.extensions import make_dsn, parse_dsn

    name = f"cdc_hb_{_uuid.uuid4().hex[:10]}"
    admin = psycopg2.connect(pg_dsn)
    admin.autocommit = True
    admin.cursor().execute(f'CREATE DATABASE "{name}"')
    try:
        con = psycopg2.connect(make_dsn(**dict(parse_dsn(pg_dsn), dbname=name)))
        con.autocommit = True
        try:
            yield con
        finally:
            con.close()
    finally:
        admin.cursor().execute(f'DROP DATABASE IF EXISTS "{name}"')
        admin.close()


@PG
def test_a_partitioned_heartbeat_is_always_kept(pg_dsn):
    """A publication of an ancestor would include a partition: never dropped."""
    with private_database(pg_dsn) as con:
        query(con, "CREATE TABLE public.hbp (id text, marker text) PARTITION BY LIST (id)")
        query(con, "CREATE TABLE public.hbp_a PARTITION OF public.hbp FOR VALUES IN ('a')")
        for name in ("hbp", "hbp_a"):
            item = dict(
                kind="heartbeat", name=f"public.{name}", source_id="shop", publication="mine"
            )
            assert capture_objects.drop_object(con, item) == "kept: in use"
        assert query(con, "SELECT to_regclass('public.hbp_a')")[0][0] is not None


@PG
def test_a_for_all_tables_publication_keeps_the_heartbeat(pg_dsn):
    """FOR ALL TABLES, in a private database so no other test's tables are published."""
    with private_database(pg_dsn) as con:
        query(con, "CREATE TABLE public.hb (id text PRIMARY KEY, marker text NOT NULL)")
        query(con, "CREATE PUBLICATION everything FOR ALL TABLES")
        item = dict(kind="heartbeat", name="public.hb", source_id="shop", publication="mine")
        assert capture_objects.heartbeat_users(con, "public.hb", "mine", "shop")[0] == [
            "everything"
        ]
        assert capture_objects.drop_object(con, item) == "kept: in use"
        query(con, "DROP PUBLICATION everything")
        assert capture_objects.drop_object(con, item) == "dropped"


@pytest.mark.parametrize("publication", ["x'; DROP TABLE y; --", "Pub", "a b"])
def test_the_predicate_checks_the_publication_itself(publication):
    """The publication is written into SQL text: users_predicates refuses a non-identifier
    whatever its caller checked."""
    with pytest.raises(ValueError):
        capture_objects.users_predicates("public.md_cdc_heartbeat", publication)
    with pytest.raises(ValueError):
        capture_objects.users_predicates("public.x'; DROP", "pub")


class _PartitionedHeartbeat:
    """An adapter whose capture objects report a partitioned heartbeat table."""

    def capture_objects(self, pg, config):
        return dict(
            database="db", can_replicate=True, slots={}, publication=[], heartbeat=[(True,)],
            heartbeat_shared=dict(publications=[ds.PARTITIONED], rows=0),
        )  # fmt: skip

    def heartbeat_statement(self, heartbeat, source_id, publication=None):
        return PostgresAdapter().heartbeat_statement(heartbeat, source_id, publication)


def test_a_partitioned_heartbeat_dry_run_says_so():
    """The approved wording, and the marker both sides use."""
    config = SimpleNamespace(
        heartbeat="public.md_cdc_heartbeat", source_id="shop", publication="pub", slot="s",
        heartbeat_writer="self",
    )  # fmt: skip
    created = dict(slot=False, publication=False, heartbeat=True)
    observed = ds.observe(None, config, 1, "s", None, created, adapter=_PartitionedHeartbeat())
    assert observed["heartbeat"] == "would keep: partitioned"
    assert f"'{ds.PARTITIONED}'" in capture_objects.USERS
