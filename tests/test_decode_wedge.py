"""PostgreSQL's decoding race at slot creation (sources/postgres/capture.py): a new slot whose
first decode fails for good with "pg_attribute catalog is missing N attribute(s)". Unit tests
with a fake connection, then PostgreSQL tests: the gate (no slot create_slot returns may hit the
race), and Recover slot on a slot that can't decode."""

import os
import threading
import time
import uuid

import psycopg2
import psycopg2.errors
import psycopg2.extras
import pytest
from test_backfill import populated  # noqa: F401 (fixture)

from cdc_flight.core.errors import SlotUnusable, SourceMismatch
from cdc_flight.core.log import ingest
from cdc_flight.core.ops.ops_ingest import slot_bad
from cdc_flight.sources.postgres import capture, epoch, replication
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.positions import STANDBY

RACE = "pg_attribute catalog is missing 3 attribute(s) for relation OID 16999"
# The race's message in each supported PostgreSQL major's wording (it changed in 14).
RACE_BY_VERSION = {
    13: "catalog is missing 3 attribute(s) for relid 22562",
    14: "pg_attribute catalog is missing 3 attribute(s) for relation OID 17352",
    15: "pg_attribute catalog is missing 3 attribute(s) for relation OID 17288",
    16: "pg_attribute catalog is missing 3 attribute(s) for relation OID 16999",
    17: "pg_attribute catalog is missing 3 attribute(s) for relation OID 16438",
    18: "pg_attribute catalog is missing 3 attribute(s) for relation OID 116713",
}


@pytest.fixture(autouse=True)
def pauses(monkeypatch):
    """create_slot's pauses between attempts, recorded instead of slept."""
    seen = []
    monkeypatch.setattr(capture.time, "sleep", seen.append)
    return seen


def race_error():
    return psycopg2.errors.InternalError_(RACE)


class Fake:
    """Records capture's statements; the peeks raise the given errors in turn (None: success)."""

    def __init__(self, peeks):
        self.peeks, self.seen = list(peeks), []

    def query(self, con, statement, params=None):
        self.seen.append(statement)
        if "pg_logical_slot_peek_binary_changes" in statement:
            error = self.peeks.pop(0)
            if error is not None:
                raise error
            return [(0,)]
        if statement.startswith("SELECT pg_") and "lsn" in statement:
            return [("0/1000",)]
        return [(1,)]


def kinds(fake):
    out = []
    for s in fake.seen:
        if "create_logical_replication_slot" in s:
            out.append("create")
        elif "peek" in s:
            out.append("peek")
        elif "drop_replication_slot" in s:
            out.append("drop")
    return out


def test_a_slot_that_hits_the_race_is_recreated_under_the_same_name(monkeypatch, caplog):
    fake = Fake([race_error(), None])
    monkeypatch.setattr(capture, "query", fake.query)
    capture.create_slot(None, "s1", publication="pub")
    assert kinds(fake) == ["create", "peek", "drop", "create", "peek"]
    assert "slot s1 was unusable at creation (PostgreSQL decoding race); recreated" in caplog.text


@pytest.mark.pg_compat("three_races")
def test_three_races_raise_slot_unusable_and_leave_no_slot(monkeypatch):
    fake = Fake([race_error()] * 3)
    monkeypatch.setattr(capture, "query", fake.query)
    with pytest.raises(SlotUnusable, match="three times in a row") as raised:
        capture.create_slot(None, "s1", publication="pub")
    assert isinstance(raised.value, SourceMismatch)
    assert kinds(fake) == ["create", "peek", "drop"] * 3


def test_another_peek_error_drops_the_slot_and_propagates(monkeypatch):
    fake = Fake([psycopg2.errors.QueryCanceled("canceling statement due to statement timeout")])
    monkeypatch.setattr(capture, "query", fake.query)
    with pytest.raises(psycopg2.errors.QueryCanceled):
        capture.create_slot(None, "s1", publication="pub")
    assert kinds(fake) == ["create", "peek", "drop"]


def test_a_failed_drop_keeps_the_original_error_and_creates_nothing_more(monkeypatch, caplog):
    fake = Fake([race_error()])
    real = fake.query

    def query(con, statement, params=None):
        if "pg_drop_replication_slot" in statement:
            fake.seen.append(statement)
            raise psycopg2.errors.ObjectInUse("replication slot is active")
        return real(con, statement, params)

    monkeypatch.setattr(capture, "query", query)
    with pytest.raises(psycopg2.errors.InternalError_):
        capture.create_slot(None, "s1", publication="pub")
    assert kinds(fake) == ["create", "peek", "drop"]
    assert "couldn't be dropped (ObjectInUse)" in caplog.text


def test_the_trial_decode_reads_the_standby_safe_position(monkeypatch):
    statements = []

    def record(con, statement, params=None):
        statements.append(statement)
        return [("0/1000",)] if "lsn" in statement and "peek" not in statement else [(0,)]

    monkeypatch.setattr(capture, "query", record)
    capture.create_slot(None, "s1", publication="pub", role=STANDBY)
    assert any("pg_last_wal_replay_lsn()" in s for s in statements)
    assert not any("pg_current_wal_lsn()" in s for s in statements)


def test_the_race_is_recognised_by_sqlstate_and_its_elog_text():
    assert capture.race(race_error())
    assert not capture.race(psycopg2.errors.InternalError_("another internal error"))
    assert not capture.race(psycopg2.errors.UndefinedObject(RACE))  # another SQLSTATE


@pytest.mark.parametrize("version", sorted(RACE_BY_VERSION))
def test_each_versions_race_message_is_recognised(version):
    message = RACE_BY_VERSION[version]
    assert capture.race(psycopg2.errors.InternalError_(message))
    assert replication._race(Result(b"XX000", message.encode()))
    assert not replication._race(Result(b"57P01", message.encode()))


def test_a_similar_catalog_message_is_not_the_race():
    for message in ("catalog is missing attributes", "pg_attribute catalog is missing"):
        assert not capture.race(psycopg2.errors.InternalError_(message))
        assert not replication._race(Result(b"XX000", message.encode()))


class Result:
    def __init__(self, sqlstate, primary):
        self.fields = {"SQLSTATE": sqlstate, "MESSAGE_PRIMARY": primary}

    def error_field(self, field):
        return self.fields[field.name]


def test_the_stream_classifies_the_race_from_the_servers_result():
    assert replication._race(Result(b"XX000", RACE.encode()))
    assert not replication._race(Result(b"XX000", b"something else"))
    assert not replication._race(Result(b"57P01", RACE.encode()))
    assert not replication._race(None)
    assert issubclass(replication.SlotRace, replication.ReplicationError)
    assert issubclass(replication.SlotRace, SlotUnusable)


def test_ingest_marks_the_current_slot_unusable_through_a_wrapped_error():
    try:
        try:
            raise replication.SlotRace(replication.SLOT_UNUSABLE)
        except replication.SlotRace as inner:
            raise RuntimeError("the reader thread failed") from inner
    except RuntimeError as outer:
        assert ingest._unusable(outer)
    assert not ingest._unusable(RuntimeError("other"))
    observe = {"slots": [dict(name="s", is_current=True), dict(name="old", is_current=False)]}
    ingest.mark_unusable(observe)
    assert observe["slots"][0]["unusable"] is True and "unusable" not in observe["slots"][1]
    assert slot_bad(observe["slots"])


def test_recover_slot_accepts_a_present_slot_only_when_it_hits_the_race(monkeypatch):
    class Config:
        publication, heartbeat_writer = "pub", "self"

    monkeypatch.setattr(capture, "trial_decode", lambda *a: (_ for _ in ()).throw(race_error()))
    assert epoch._decode_race(None, Config, "s1") is True
    monkeypatch.setattr(capture, "trial_decode", lambda *a: None)
    assert epoch._decode_race(None, Config, "s1") is False
    monkeypatch.setattr(
        capture,
        "trial_decode",
        lambda *a: (_ for _ in ()).throw(psycopg2.errors.QueryCanceled("timeout")),
    )
    # Couldn't be checked: neither recovered nor "nothing to recover"; the action says retry.
    assert epoch._decode_race(None, Config, "s1") == "QueryCanceled"


# PostgreSQL ------------------------------------------------------------------------------------


@pytest.fixture
def raced_database():
    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    name = f"wedge_{uuid.uuid4().hex[:10]}"
    admin = psycopg2.connect(dsn)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"CREATE DATABASE {name}")
    db_dsn = psycopg2.extensions.make_dsn(dsn, dbname=name)
    try:
        yield db_dsn
    finally:
        with admin.cursor() as cur:
            cur.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE database=%s AND NOT active",
                [name],
            )
            cur.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        admin.close()


def _autocommit(dsn):
    con = psycopg2.connect(dsn)
    con.autocommit = True
    return con


def _stream(dsn, slot):
    """Stream the slot for a moment: None, or the error's first line."""
    con = psycopg2.connect(dsn, connection_factory=psycopg2.extras.LogicalReplicationConnection)
    try:
        cur = con.cursor()
        cur.start_replication(
            slot_name=slot, decode=False, options={"proto_version": "1", "publication_names": "p"}
        )
        end = time.monotonic() + 0.3
        while time.monotonic() < end:
            cur.read_message()
            time.sleep(0.01)
        return None
    except psycopg2.Error as exc:
        return str(exc).strip().splitlines()[0]
    finally:
        con.close()


@pytest.mark.postgres
@pytest.mark.pg_compat("trial_decode")
def test_no_slot_create_slot_returns_hits_the_race_under_concurrent_ddl(raced_database, caplog):
    """The gate: another session creates and alters tables while slots are created. Every slot
    create_slot returns streams cleanly, after its raced tables get changes first."""
    seconds = float(os.getenv("CDC_TEST_WEDGE_SECONDS", "15"))
    setup = _autocommit(raced_database)
    with setup.cursor() as cur:
        cur.execute("CREATE TABLE published (id int PRIMARY KEY)")
        cur.execute("CREATE PUBLICATION p FOR TABLE published")
    stop, made, failures = threading.Event(), [], []

    def ddl():
        con = _autocommit(raced_database)
        n = 0
        try:
            while not stop.is_set():
                n += 1
                with con.cursor() as cur:
                    cur.execute(f"CREATE TABLE t{n} (a int, b int, c text)")
                    cur.execute(f"ALTER TABLE t{n} REPLICA IDENTITY FULL")
                    cur.execute(f"INSERT INTO t{n} VALUES (1, 2, 'x')")
                made.append(n)
        finally:
            con.close()

    worker = threading.Thread(target=ddl, daemon=True)
    worker.start()
    slots = recreated = 0
    deadline = time.monotonic() + seconds
    try:
        while time.monotonic() < deadline:
            slots += 1
            name = f"gate_{slots}"
            try:
                capture.create_slot(setup, name, publication="p")
            except SlotUnusable:
                recreated += 1
                continue
            time.sleep(1.0)
            with setup.cursor() as cur:  # the latest raced tables change first
                for n in made[-5:]:
                    cur.execute(f"INSERT INTO t{n} VALUES (2, 3, 'y')")
            error = _stream(raced_database, name)
            if error is not None:
                failures.append((name, error))
            for _ in range(100):
                try:
                    capture.drop_slot(setup, name)
                    break
                except psycopg2.errors.ObjectInUse:
                    time.sleep(0.05)
    finally:
        stop.set()
        worker.join(timeout=10)
        setup.close()
    recreates = caplog.text.count("was unusable at creation")
    # Shown with -rP/-s: a pass with recreates > 0 shows M1 engaged in this run.
    print(f"gate: {slots} slots, {recreates} recreated after the race, {recreated} unusable")
    assert slots > 3 and made, (slots, len(made))
    assert failures == [], (failures, recreates)


@pytest.mark.postgres
@pytest.mark.pg_compat("recover_present")
def test_recover_slot_takes_a_slot_that_cant_decode_and_nothing_restarts_from_the_log(
    stores,
    populated,  # noqa: F811
    monkeypatch,
):
    """A slot that looks healthy but can't decode: ingest marks it unusable, Recover slot (the
    slot_lost transition) accepts it instead of "nothing to recover", and afterwards no table can
    start from the log (a log-only start's evidence is the old slot's), so every table resyncs."""
    from test_epoch_pg import drop_slot

    from cdc_flight.core.apply.apply import ApplyError
    from cdc_flight.core.apply.apply_run import ApplyRun
    from cdc_flight.core.log.ingest import run_once
    from cdc_flight.sources.postgres.epoch import begin_epoch

    source, _, config, log, backfill = populated
    new_slot = config.slot + "_e2"
    try:
        assert run_once(config, log, adapter=PostgresAdapter()).status == "drained"

        # The stream fails with PostgreSQL's race (forced: the race itself is timing-dependent).
        real_read = replication.ReplicationStream.read

        def raced(self, *args, **kwargs):
            raise replication.SlotRace(replication.SLOT_UNUSABLE)

        monkeypatch.setattr(replication.ReplicationStream, "read", raced)
        source.execute("INSERT INTO pairs VALUES (9,'during',1)")
        observe = {}
        with pytest.raises(BaseException) as raised:
            run_once(config, log, observe=observe, adapter=PostgresAdapter())
        assert ingest._unusable(raised.value)
        assert slot_bad(observe["slots"])
        monkeypatch.setattr(replication.ReplicationStream, "read", real_read)

        # Without the race, Recover slot refuses a slot that holds the log; with it, it recovers.
        monkeypatch.setattr(capture, "trial_decode", lambda *a: None)
        with pytest.raises(epoch.EpochError, match="nothing to recover"):
            begin_epoch(config, log, 2, "slot_lost")

        def race_on_the_old_slot(con, name, publication, role="primary"):
            if name == config.slot:
                raise race_error()

        monkeypatch.setattr(capture, "trial_decode", race_on_the_old_slot)
        result = begin_epoch(config, log, 2, "slot_lost")
        assert (result.status, result.epoch, result.slot) == ("begun", 2, new_slot)

        apply = ApplyRun(stores[0].con, backfill.config)
        # Whichever check refuses first (the key version the new epoch records, or the epoch
        # itself), no table can start from the log: each one needs a backfill.
        for name in ("big", "pairs"):
            with pytest.raises(ApplyError, match="use (a )?backfill"):
                apply.start_from_log(f"{source.schema}.{name}", accept_incomplete=True)
    finally:
        drop_slot(source, new_slot)


# The race's pg_class form at creation ("could not map filenode/filenumber ... to relation OID") -----

UNMAPPED = {
    "13-15": 'could not map filenode "base/16384/1155297" to relation OID',
    "16+": 'could not map filenumber "base/16384/1155297" to relation OID',
}


@pytest.mark.parametrize("wording", sorted(UNMAPPED))
def test_a_new_slot_that_hits_the_unmapped_file_form_is_recreated(monkeypatch, caplog, wording):
    fake = Fake([psycopg2.errors.InternalError_(UNMAPPED[wording]), None])
    monkeypatch.setattr(capture, "query", fake.query)
    capture.create_slot(None, "s1", publication="pub")
    assert kinds(fake) == ["create", "peek", "drop", "create", "peek"]
    assert "a relation file without its catalog row); recreated" in caplog.text


def test_three_unmapped_file_failures_raise_slot_unusable(monkeypatch):
    fake = Fake([psycopg2.errors.InternalError_(UNMAPPED["16+"])] * 3)
    monkeypatch.setattr(capture, "query", fake.query)
    with pytest.raises(SlotUnusable, match="three times in a row"):
        capture.create_slot(None, "s1", publication="pub")
    assert kinds(fake) == ["create", "peek", "drop"] * 3


@pytest.mark.parametrize("wording", sorted(UNMAPPED))
def test_only_create_slot_counts_the_unmapped_file_form(wording):
    """On an established slot (ingest's stream, Recover slot's gate) the text can have other causes:
    race(), race_message() and the stream's _race stay the attribute wording only (frozen v0.4.0)."""
    message = UNMAPPED[wording]
    assert capture.creation_wedge(psycopg2.errors.InternalError_(message))
    assert not capture.race(psycopg2.errors.InternalError_(message))
    assert not capture.race_message("XX000", message)
    assert not replication._race(Result(b"XX000", message.encode()))
    assert capture.RACE_TEXT.pattern == (
        r"catalog is missing \d+ attribute\(s\) for rel(?:id|ation OID) \d+"
    )
    assert not capture.creation_wedge(psycopg2.errors.UndefinedObject(message))  # another SQLSTATE
    assert not capture.creation_wedge(psycopg2.errors.InternalError_("another internal error"))


def test_each_recreate_waits_longer_and_the_last_attempt_never_waits(monkeypatch, pauses):
    """A pause lets the DDL that straddled the slot's consistent point commit first."""
    fake = Fake([psycopg2.errors.InternalError_(UNMAPPED["16+"])] * 3)
    monkeypatch.setattr(capture, "query", fake.query)
    with pytest.raises(SlotUnusable):
        capture.create_slot(None, "s1", publication="pub")
    assert pauses == [capture.RETRY_PAUSE, 2 * capture.RETRY_PAUSE]
    pauses.clear()
    fake = Fake([race_error(), None])
    monkeypatch.setattr(capture, "query", fake.query)
    capture.create_slot(None, "s1", publication="pub")
    assert pauses == [capture.RETRY_PAUSE]  # one recreate, one pause; none after success
