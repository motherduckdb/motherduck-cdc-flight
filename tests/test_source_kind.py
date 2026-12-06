"""R7: the store's source kind (protocol_v2.source_kind; core/kinds.py, dev-docs/sources.md).

0.4.0 never writes a kind: a PostgreSQL store keeps NULL. Every opener reads it beside its
min_reader gate, never naming the column: a store from before 0.4.0 lacks it until its ingest
adds it (once, under the lease), and an apply or backfill can open the store first. NULL, a missing
column and a hand-written 'postgres' are PostgreSQL; any other kind is refused before a write.
"""

import duckdb
import pytest
from test_roundtrips import RUNNERS, Counting, attach_mirror, make_config, registered_log

from cdc_flight.core import kinds
from cdc_flight.core.errors import SourceMismatch
from cdc_flight.core.log.ingest_log import IngestLog
from cdc_flight.core.log.retention2 import Retention2
from cdc_flight.core.log.unit_store import UnitReader
from cdc_flight.core.ops import audits
from cdc_flight.core.runtime.runtime import open_log

PROTOCOL = '"rt"."rt".protocol_v2'
TABLES = [dict(oid=1, schema="public", name="items", keys=["id"])]


@pytest.fixture
def store(tmp_path):
    """A registered local store, its log on a counting connection."""
    con = duckdb.connect(str(tmp_path / "rt.duckdb"))
    con.execute("SET TimeZone='UTC'")
    config = make_config()
    counting = Counting(con, '"rt"."rt".')
    log = IngestLog(counting, config)
    log.initialize()
    log.register(("system", 1), 0, TABLES)
    counting.take()
    yield con, config, log, counting
    con.close()


def without_the_column(con):
    """As a store created before 0.4.0: protocol_v2 has no source_kind."""
    con.execute(f"ALTER TABLE {PROTOCOL} DROP COLUMN source_kind")


def set_kind(con, kind):
    con.execute(f"UPDATE {PROTOCOL} SET source_kind=? WHERE id=1", [kind])


def columns(con):
    return {
        r[0]
        for r in con.execute(
            "SELECT column_name FROM duckdb_columns() WHERE database_name='rt' "
            "AND schema_name='rt' AND table_name='protocol_v2'"
        ).fetchall()
    }


# The openers: each command's first read of protocol_v2 (with its min_reader gate) -------------
# runtime.open_log: ingest, preflight's registered path, the actions and lifecycle commands;
# IngestLog2._protocol (initialize, acquire) and unit_position: ingest and the guarded actions;
# UnitReader.head: apply, backfill's catch-up and compaction; Retention2.initialize: compaction and
# the retention reads; audits' log statement.


def open_runtime(con, config):
    return open_log(con, config)


def open_reader(con, config):
    return UnitReader(con, config).head()


def open_retention(con, config):
    return Retention2(con, config.database, config.source_id).initialize()


def open_position(con, config):
    return IngestLog(con, config).unit_position()


OPENERS = {
    "runtime.open_log": open_runtime,
    "UnitReader.head": open_reader,
    "Retention2.initialize": open_retention,
    "IngestLog2.unit_position": open_position,
}


def audit_protocol(con):
    """audits' protocol value, from the statement audits runs (its first nested select)."""
    statement = audits._log_sql('"rt"."rt".', True)
    return con.execute(statement, [audits.ROW_CAP + 1]).fetchone()[0]


@pytest.mark.parametrize("opener", sorted(OPENERS))
def test_a_store_without_the_column_opens_as_postgresql(store, opener):
    con, config, _, _ = store
    without_the_column(con)
    OPENERS[opener](con, config)  # no binder error, no refusal
    assert "source_kind" not in columns(con)  # an opener never adds it


def test_audits_read_a_store_without_the_column_as_postgresql(store):
    con, _, _, _ = store
    without_the_column(con)
    assert audit_protocol(con)["source_kind"] is None
    assert kinds.supported(audit_protocol(con)["source_kind"])


@pytest.mark.parametrize("opener", sorted(OPENERS))
@pytest.mark.parametrize("kind", [None, "postgres"])
def test_null_and_a_hand_written_postgres_open(store, opener, kind):
    con, config, _, _ = store
    set_kind(con, kind)
    OPENERS[opener](con, config)


@pytest.mark.parametrize("opener", sorted(OPENERS))
def test_another_kind_is_refused_by_each_opener(store, opener):
    con, config, _, _ = store
    set_kind(con, "mysql")
    with pytest.raises(SourceMismatch, match="unsupported source kind 'mysql'"):
        OPENERS[opener](con, config)


def test_audits_are_inconclusive_on_another_kind(store):
    con, _, _, _ = store
    set_kind(con, "mysql")
    assert not kinds.supported(audit_protocol(con)["source_kind"])


# Ingest: the lease, the one ALTER, and the refusal before any write ---------------------------


def test_ingest_adds_the_column_once_under_its_lease_then_never(store):
    con, config, log, counting = store
    without_the_column(con)
    log.acquire("first")
    taken = counting.take()
    assert taken.count("alter:protocol_v2") == 1
    assert "source_kind" in columns(con)
    assert con.execute(f"SELECT source_kind FROM {PROTOCOL}").fetchone() == (None,)
    log.release()
    counting.take()
    log.acquire("second")
    assert "alter:protocol_v2" not in counting.take()


def test_a_fresh_store_has_the_column_and_ingest_runs_no_alter(store):
    con, _, log, counting = store
    assert "source_kind" in columns(con)
    assert con.execute(f"SELECT source_kind FROM {PROTOCOL}").fetchone() == (None,)
    log.acquire("run")
    assert "alter:protocol_v2" not in counting.take()


def test_ingest_refuses_another_kind_before_any_write(store):
    con, _, log, counting = store
    set_kind(con, "mysql")
    before = con.execute('SELECT token,holder FROM "rt"."rt".source WHERE id=1').fetchone()
    with pytest.raises(SourceMismatch, match="unsupported source kind 'mysql'"):
        log.acquire("run")
    writes = [k for k in counting.take() if k.split(":")[0] in ("insert", "update", "alter")]
    assert writes == []
    assert con.execute('SELECT token,holder FROM "rt"."rt".source WHERE id=1').fetchone() == before


def test_initialize_on_a_registered_store_refuses_another_kind(store):
    con, _, log, _ = store
    set_kind(con, "mysql")
    with pytest.raises(SourceMismatch, match="unsupported source kind"):
        log.initialize()


def test_the_check_names_the_kind_and_accepts_only_postgresql():
    assert kinds.check(None) == kinds.check("postgres") == "postgres"
    with pytest.raises(SourceMismatch) as raised:
        kinds.check("mysql")
    assert str(raised.value) == "unsupported source kind 'mysql': this build supports postgres"


# apply and backfill: their initialize reads the stored protocol before any mirror DDL ----------


@pytest.fixture
def mirror(tmp_path):
    """A registered local store plus its mirror, as apply and backfill attach them
    (test_roundtrips' mirror)."""
    con = duckdb.connect(str(tmp_path / "rt.duckdb"))
    con.execute("SET TimeZone='UTC'")
    attach_mirror(con, tmp_path)
    registered_log(con)
    yield Counting(con, '"rt"."rt".', '"rt_mirror"._cdc.')
    con.close()


@pytest.mark.parametrize("command", sorted(RUNNERS))
def test_apply_and_backfill_open_a_store_without_the_column(mirror, command):
    cls, config_cls, _ = RUNNERS[command]
    without_the_column(mirror.con)
    cls(mirror, config_cls("rt", ("public.items",), database="rt")).initialize()
    assert "create:schema" in mirror.take()


@pytest.mark.parametrize("command", sorted(RUNNERS))
def test_apply_and_backfill_refuse_another_kind_before_any_write(mirror, command):
    cls, config_cls, _ = RUNNERS[command]
    set_kind(mirror.con, "mysql")
    mirror.take()
    with pytest.raises(SourceMismatch, match="unsupported source kind 'mysql'"):
        cls(mirror, config_cls("rt", ("public.items",), database="rt")).initialize()
    assert mirror.take() == ["read:unit_position"]  # the gate's read, and nothing after it


# The baked kind against the store's: every opener refuses a mismatch before any write ---------
# (Backend2.setup_exclusions' check runs after IngestLog2.acquire's, which refuses first.)

from kind_fixtures import MEMORY, second_kind  # noqa: E402, F401 (fixture)

MISMATCH = "this Flight was deployed for a 'memory' source, but the store's kind is 'postgres'"


@pytest.fixture(autouse=True)
def _unbaked(monkeypatch):
    """The baked kind is process state: no test's bake reaches the next (xdist reuses workers)."""
    monkeypatch.setattr(kinds, "_baked", None)


@pytest.mark.parametrize("opener", sorted(OPENERS))
def test_each_opener_refuses_a_store_of_another_kind_than_the_baked_one(store, opener, second_kind):  # noqa: F811
    con, config, _, _ = store
    kinds.bake(MEMORY)
    with pytest.raises(SourceMismatch, match=f"^{MISMATCH}$"):
        OPENERS[opener](con, config)


def test_ingest_refuses_the_mismatch_before_any_write(store, second_kind):  # noqa: F811
    con, _, log, counting = store
    kinds.bake(MEMORY)
    before = con.execute('SELECT token,holder FROM "rt"."rt".source WHERE id=1').fetchone()
    with pytest.raises(SourceMismatch, match=f"^{MISMATCH}$"):
        log.acquire("run")
    writes = [k for k in counting.take() if k.split(":")[0] in ("insert", "update", "alter")]
    assert writes == []
    assert con.execute('SELECT token,holder FROM "rt"."rt".source WHERE id=1').fetchone() == before


@pytest.mark.parametrize("command", sorted(RUNNERS))
def test_apply_and_backfill_refuse_the_mismatch_before_any_write(mirror, command, second_kind):  # noqa: F811
    cls, config_cls, _ = RUNNERS[command]
    kinds.bake(MEMORY)
    mirror.take()
    with pytest.raises(SourceMismatch, match=f"^{MISMATCH}$"):
        cls(mirror, config_cls("rt", ("public.items",), database="rt")).initialize()
    assert mirror.take() == ["read:unit_position"]


def test_the_baked_kind_passes_the_check_on_a_store_of_its_kind(store, second_kind):  # noqa: F811
    """A matching kind passes the kind check (its store then goes on to the format registry, which
    has no format for the test-only kind: that refusal is the format layer's, after this check)."""
    con, _, _, _ = store
    set_kind(con, MEMORY)
    kinds.bake(MEMORY)
    assert kinds.check(MEMORY) == MEMORY and kinds.consistent(MEMORY)
    assert not kinds.consistent(None)  # a postgres store, for a memory Flight


def test_nothing_baked_is_todays_behaviour(store):
    con, config, _, _ = store
    for opener in OPENERS.values():
        opener(con, config)


def test_audits_are_inconclusive_on_a_mismatch(store, second_kind):  # noqa: F811
    con, _, _, _ = store
    kinds.bake(MEMORY)
    value = audit_protocol(con)["source_kind"]
    assert kinds.supported(value) and not kinds.consistent(value)
    report, _ = audits.audit(con, "rt", "rt")
    assert not report.ok
    assert all(f.verdict == "inconclusive" for f in report.findings)
