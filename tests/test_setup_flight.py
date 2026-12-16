"""The Setup Flight end to end (deploy/setup_flight.py), on a local DuckDB standing in for MotherDuck:
its MD_* functions, CREATE SHARE and CREATE DATABASE are answered by FakeMDCon; cdc_ops, cdc_deploy
and cdc_internal are local files. deploy_flights' MD is test_deploy_flights' FakeMD.

- Every PostgreSQL driver's connect raises: bootstrap, reach, check, status and discard all complete
  without one (the Setup Flight has no PostgreSQL credentials; reach is a socket probe).
- The grep test: a fixture host, database and user go through every action (the draft's answers,
  status back_to=A with the host as an item), and none of them is in any cdc_ops table afterwards,
  the audit included.
- check writes no cdc_ops.flights row (the Preflight Flight's id stays in cdc_deploy), so the
  half-set-up source isn't in the alert view's source list.
"""

import io
import json
import re
import uuid
from contextlib import redirect_stdout
from pathlib import Path

import duckdb
import psycopg2
import pytest
from test_deploy_flights import FakeMD

from cdc_flight.core.setup import store
from cdc_flight.deploy import deploy_dive, deploy_flights, setup_flight
from cdc_flight.sources.postgres import capture_objects as pg_setup

ROOT = Path(__file__).resolve().parents[1]
# A placeholder such as "<the guarded block …>" (the SQL's own "<>" operator isn't one).
PLACEHOLDER = re.compile(r"<[a-z][a-z _-]*>")
HOST = "db-fixture-7.cluster-abc.us-east-1.rds.amazonaws.com"
DATABASE = "fixturedb_q42"
USER = "fixture_role_x9"
ORG = "my-org"
OWNER = "owner"
REPORT = dict(
    status="report",
    ready=True,
    check=[
        dict(id="version", ok=True, value="16"),
        dict(id="encoding", ok=True, value="UTF8"),
        dict(id="wal_level", ok=True, value="logical"),
        dict(id="wal_cap", ok=True, value="20GB"),
        dict(id="slots", ok=True, value="8/10"),
        dict(id="senders", ok=True, value="8/10"),
        dict(id="slot_leftover", ok=True, value=None),
        dict(id="tables", ok=True, value="2/2"),
        dict(id="rehearsal", ok=True, value=None),
    ],
    full=dict(
        rehearsal=None,
        tables=[dict(table="public.orders", ok=True), dict(table="public.memos", ok=False)],
        client_addr="10.20.30.40",
    ),
)


class Result:
    def __init__(self, rows, names=("value",)):
        self.rows = list(rows)
        self.description = [(n,) for n in names]

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class FakeMDCon:
    """A local DuckDB connection that answers MotherDuck's own statements."""

    def __init__(self, tmp_path, report=REPORT):
        self.real = duckdb.connect()
        self.tmp = tmp_path
        self.shares, self.dives, self.runs, self.deleted = [], [], [], []
        self.secrets = {"cdc_shop_pg"}
        self.report = report
        self.log_lines = []  # lines between "starting" and the report, oldest first
        self.run_states = []  # statuses MD_GET_FLIGHT_RUN returns before SUCCEEDED
        self.statements = []
        self.no_self_flight = False

    def _attach(self, name):
        have = {
            r[0]
            for r in self.real.execute("SELECT database_name FROM duckdb_databases()").fetchall()
        }
        if name not in have:
            self.real.execute(f"ATTACH '{self.tmp / (name + '.duckdb')}' AS {name}")

    def execute(self, sql, params=None):
        self.statements.append(sql)
        params = list(params or [])
        created = re.match(r"CREATE DATABASE IF NOT EXISTS \"?(\w+)\"?", sql)
        if created:
            self._attach(created.group(1))
            return Result([])
        if sql.startswith("ATTACH IF NOT EXISTS 'md:"):
            return Result([])
        if "current_user" in sql and sql.strip().startswith("SELECT current_user"):
            return Result([(OWNER,)])
        if sql == "SELECT * FROM md_user_info()":
            # md_user_info()'s columns, as a token reads them (the region last)
            names = ("user_id", "username", "org_id", "org_name", "org_type", "region")
            return Result([("u1", OWNER, "o1", ORG, "business", ORG_REGION)], names)
        if "md_user_info()" in sql:
            return Result([(ORG,)])
        if "MD_LIST_DATABASE_SHARES" in sql:
            return Result([(s,) for s in self.shares])
        if sql.startswith("CREATE SHARE"):
            url = f"md:_share/cdc_ops/{uuid.uuid4()}"
            self.shares.append(url)
            return Result([(url,)])
        if "FROM MD_LIST_DIVES()" in sql:
            title = params[0] if params else re.search(r"title = '([^']*)'", sql).group(1)
            hits = [d for d in self.dives if d == title]
            return Result(
                [(len(hits),)] if "count(*)" in sql else [(str(uuid.uuid4()),) for _ in hits]
            )
        if "MD_CREATE_DIVE" in sql:
            self.dives.append(re.search(r"title = '([^']*)'", sql).group(1))
            return Result([(str(uuid.uuid4()),)])
        if "MD_GET_FLIGHT(" in sql and "flight_name" not in sql and self.no_self_flight:
            return Result([])
        if "MD_GET_FLIGHT(" in sql:
            return Result([(OWNER,)] if "owner_name FROM" in sql and "flight_name" not in sql
                          else [("cdc-shop-preflight", OWNER, "ACTIVE")])  # fmt: skip
        # A run is (flight_id, run_number), as on MotherDuck: neither MD_GET_FLIGHT_RUN nor
        # MD_GET_FLIGHT_LOGS takes run_id (the remote binding test DESCRIBEs the real texts).
        if "MD_RUN_FLIGHT" in sql:
            assert sql.startswith("SELECT flight_id, run_number FROM MD_RUN_FLIGHT(flight_id := ?")
            self.runs.append((params, sql))
            return Result([(uuid.UUID(params[0]), len(self.runs))])
        if "MD_GET_FLIGHT_RUN" in sql and self.run_states:
            return Result([(self.run_states.pop(0),)])
        if "MD_GET_FLIGHT_RUN" in sql:
            assert "(flight_id := ?::UUID, run_number := ?)" in sql
            assert params == [self.runs[-1][0][0], len(self.runs)]
            return Result([("SUCCEEDED",)])
        if "MD_GET_FLIGHT_LOGS" in sql:
            assert "(flight_id := ?::UUID, run_number := ?)" in sql
            assert sql.endswith("ORDER BY line_number DESC")
            assert params == [self.runs[-1][0][0], len(self.runs)]
            lines = list(enumerate(["starting", *self.log_lines, json.dumps(self.report)]))
            return Result([(line,) for _, line in sorted(lines, reverse=True)])
        if "MD_DELETE_FLIGHT" in sql:
            self.deleted.append(params[0])
            return Result([(1,)])
        if "duckdb_secrets()" in sql:
            return Result([(1,)] if params and params[0] in self.secrets else [])
        if sql.startswith("CREATE SNAPSHOT"):
            return Result([])
        return self.real.execute(sql, params)

    def close(self):
        pass

    def __getattr__(self, name):  # interrupt() and the rest: the real connection's
        return getattr(self.real, name)


def no_driver(*args, **kwargs):
    raise AssertionError("the Setup Flight connected to PostgreSQL through a driver")


def current(md, source="shop"):
    """The current draft, as the Setup Flight reads it (store.current: the run log decides)."""
    return store.current(md.real, source)[0]


class Probe:
    """The source kind's adapter, as the Setup Flight uses it: the reach probe and discard's DBA
    lines (the real PostgreSQL statements)."""

    def __init__(self, code="reach_ok"):
        self.code, self.calls = code, []

    def heartbeat_statement(self, heartbeat, source_id, publication=None):
        return pg_setup.heartbeat_statement(heartbeat, source_id, publication)

    def publication_drop_statement(self, publication):
        return pg_setup.publication_drop_statement(publication)

    def role_drop_statement(self, role):
        return pg_setup.role_drop_statement(role)

    def slot_drop_statement(self, slot):
        return pg_setup.slot_drop_statement(slot)

    def heartbeat_job_unschedule(self, source_id):
        from cdc_flight.sources.postgres.heartbeat_job import unschedule_sql

        return unschedule_sql(source_id)

    def tls_probe(self, host, port, ca_pem=None):
        self.calls.append((host, port))
        ok = self.code == "reach_ok"
        return dict(
            tcp=True, tls=ok or self.code == "reach_name_mismatch", name_match=ok, code=self.code
        )


@pytest.fixture
def md(tmp_path, monkeypatch):
    con = FakeMDCon(tmp_path)
    fake = FakeMD(org=ORG, user=OWNER, secrets=("cdc_shop_pg",))
    monkeypatch.setattr(setup_flight.duckdb, "connect", lambda *a, **k: con)
    monkeypatch.setattr(deploy_flights, "MD", lambda c: fake)
    monkeypatch.setattr(deploy_dive, "dive_source", lambda share, path=None: f"// {share}")
    monkeypatch.setattr(
        setup_flight, "_attach", lambda c, name: name in {
            r[0] for r in con.real.execute("SELECT database_name FROM duckdb_databases()").fetchall()
        },
    )  # fmt: skip
    monkeypatch.setattr(setup_flight, "_exists", setup_flight._attach)
    # No PostgreSQL driver may connect, through any path.
    monkeypatch.setattr(psycopg2, "connect", no_driver)
    try:
        import psycopg

        monkeypatch.setattr(psycopg, "connect", no_driver)
        monkeypatch.setattr(psycopg.Connection, "connect", classmethod(no_driver))
        # libpq's own connect (psycopg.pq is a C type: its generator is patched instead).
        monkeypatch.setattr(psycopg.generators, "connect", no_driver)
    except ImportError:
        pass
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "test-not-a-token")
    con.fake = fake
    return con


def run(env, probe=None, **extra):
    environ = {"MOTHERDUCK_FLIGHT_RUN_ID": str(uuid.uuid4()), **env, **extra}
    out = io.StringIO()
    with redirect_stdout(out):
        code = setup_flight.main(environ, adapter=probe or Probe())
    return code, json.loads(out.getvalue().splitlines()[-1]), environ["MOTHERDUCK_FLIGHT_RUN_ID"]


def bootstrap(md):
    return run(dict(CDC_ACTION="bootstrap", CDC_CONFIRM=f"BOOTSTRAP {ORG}", CDC_VISIBILITY="owner"))


ORG_REGION = "us-west-2"

ANSWERS = dict(
    provider="rds",
    host=HOST,
    port=5432,
    database=DATABASE,
    tables=[["public", "orders"], ["sales", "*"]],
    source_id="shop",
    region="us-east-1",
    role=USER,
)


def store_draft(md, source="shop", answers=ANSWERS):
    """The draft action, dry run then real run: the answers hold the host, database and user."""
    environ = dict(CDC_ACTION="draft", CDC_SOURCE_ID=source, CDC_ANSWERS=json.dumps(answers))
    code, out, preview = run(dict(environ, CDC_DRY_RUN="1"))
    assert (code, out["status"]) == (0, "would"), out
    code, out, _ = run(dict(environ, CDC_PREVIEW_ID=preview))
    assert (code, out["code"]) == (0, "draft_ok"), out
    return out["draft_sha256"]


def ops_text(md):
    """Every cdc_ops table's rows, as text."""
    tables = md.real.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = 'cdc_ops'"
    ).fetchall()
    return "\n".join(
        json.dumps(
            md.real.execute(f'SELECT COLUMNS(*)::VARCHAR FROM cdc_ops.main."{t}"').fetchall()
        )
        for (t,) in tables
    )


def test_bootstrap_creates_the_databases_share_and_dive_once(md):
    code, out, _ = bootstrap(md)
    assert (code, out["status"]) == (0, "done"), out
    assert set(out["created"]) == {"cdc_ops", "cdc_deploy", "share", "dive"}
    assert [s for s in md.statements if s.startswith("CREATE SHARE")] == [
        'CREATE SHARE "cdc_ops" FROM "cdc_ops" (ACCESS RESTRICTED, VISIBILITY HIDDEN, UPDATE AUTOMATIC)'
    ]
    code, again, _ = bootstrap(md)
    assert (code, again["status"]) == (0, "already") and again["created"] == []
    assert len(md.shares) == 1 and len(md.dives) == 1


REAL_MD = deploy_flights.MD  # the md fixture patches deploy_flights.MD to FakeMD
REAL_CONNECT = duckdb.connect  # and duckdb.connect to FakeMDCon
SNAPSHOT = json.loads((ROOT / "dive" / "queries.snapshot.json").read_text())


def registry(md):
    return md.real.execute(
        "SELECT source_id, command, flight_id, flight_name, schedule FROM cdc_ops.main.flights "
        "ORDER BY source_id, command"
    ).fetchall()


def bootstrap_as(md, flight_id):
    return run(
        dict(CDC_ACTION="bootstrap", CDC_CONFIRM=f"BOOTSTRAP {ORG}", CDC_VISIBILITY="owner"),
        MOTHERDUCK_FLIGHT_ID=flight_id,
    )


def test_bootstrap_registers_the_setup_flight_where_the_cli_and_the_dive_find_it(md):
    """An empty org: bootstrap writes cdc_ops.flights ('*', 'setup', its own Flight id), once.
    The CLI's next action (draft) finds the Flight through it, and so does the Dive's
    actionFlights query (dive/src/flights.ts reads flights['*'].setup)."""
    from cdc_flight.deploy import setup_cli

    flight = str(uuid.uuid4())
    assert setup_cli.find_flight(md.real) is None  # no cdc_ops yet
    code, out, _ = bootstrap_as(md, flight)
    assert (code, out["status"]) == (0, "done"), out
    assert "registry" in out["created"]
    assert registry(md) == [("*", "setup", flight, setup_flight.NAME, "none")]
    code, again, _ = bootstrap_as(md, flight)
    assert (code, again["status"], again["created"]) == (0, "already", [])
    assert "registry" in again["already"] and len(registry(md)) == 1
    assert setup_cli.find_flight(md.real) == flight
    md.real.execute("DETACH cdc_ops")
    with REAL_CONNECT() as con:
        con.execute(f"ATTACH '{md.tmp / 'cdc_ops.duckdb'}' AS ops (READ_ONLY)")
        rows = con.execute(SNAPSHOT["queries"]["actionFlights"]["all"]).fetchall()
    assert rows == [("*", "setup", flight)]


def test_bootstrap_again_registers_a_setup_flight_an_earlier_bootstrap_left_unregistered(md):
    """An org bootstrapped by a release that wrote no registry row: running bootstrap again
    from the same Flight registers it, and a recreated Setup Flight replaces the stale id."""
    assert bootstrap(md)[0] == 0  # outside a Flight: no id to register
    assert registry(md) == []
    flight = str(uuid.uuid4())
    code, out, _ = bootstrap_as(md, flight)
    assert (code, out["status"], out["created"]) == (0, "done", ["registry"]), out
    assert registry(md) == [("*", "setup", flight, setup_flight.NAME, "none")]
    other = str(uuid.uuid4())
    assert bootstrap_as(md, other)[1]["created"] == ["registry"]
    assert [r[2] for r in registry(md)] == [other]


def older_setup_flight(md, release, package=None):
    """A Setup Flight from `release` (or pinned to the commit `package` at that version),
    declaring one config key fewer than this release's (as a release before a new key would):
    MotherDuck refuses a run that sends an undeclared key."""
    d = setup_flight.definition(package or release, release)
    config = dict(d.config)
    config.pop("CDC_ITEMS")
    return md.fake.add(
        d.name, source_code=d.source_code, requirements_txt=d.requirements_txt,
        config=config, max_runtime_sec=d.max_runtime_sec, metadata={"chart": d.chart},
    )  # fmt: skip


def test_the_cli_brings_an_unregistered_older_setup_flight_to_its_release_then_registers_it(
    md, monkeypatch
):
    """An org with a cdc-setup Flight on an older stub and no registry row (an earlier release's
    bootstrap wrote none): `setup bootstrap` from this client finds no row, reuses that Flight
    after updating it to the client's release, and that release's bootstrap registers it. One
    Flight, on the new release, under ('*', 'setup')."""
    from cdc_flight.deploy import origin, setup_cli

    old = older_setup_flight(md, "0.5.0rc1")
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    assert setup_cli.find_flight(md.real) is None
    printed = io.StringIO()
    assert setup_cli.create_flight(md.real, out=printed) == old
    assert printed.getvalue() == (
        "Updated the Flight cdc-setup from release 0.5.0rc1 to release 0.5.0rc2.\n"
    )
    assert [f["flight_id"] for f in md.fake.flights(True)] == [old]
    now = md.fake.state(old)[1]
    new = setup_flight.definition("0.5.0rc2", "0.5.0rc2")
    assert (now["source_code"], now["requirements_txt"]) == (new.source_code, new.requirements_txt)
    assert now["config"] == new.config and set(new.config) == set(setup_cli.KEYS)
    assert len(md.fake.flights_[old]["versions"]) == 2
    printed = io.StringIO()
    assert setup_cli.create_flight(md.real, out=printed) == old  # current: no further version
    assert printed.getvalue() == ""
    assert len(md.fake.flights_[old]["versions"]) == 2
    code, out, _ = bootstrap_as(md, old)  # the run of that Flight, now on the new release
    assert (code, out["status"]) == (0, "done") and "registry" in out["created"], out
    assert registry(md) == [("*", "setup", old, setup_flight.NAME, "none")]
    assert setup_cli.find_flight(md.real) == old


def test_the_cli_never_downgrades_a_newer_setup_flight(md, monkeypatch):
    """An older client never brings a newer Setup Flight down to its own release: refused, with
    both releases named, and the Flight unchanged."""
    from cdc_flight.deploy import origin, setup_cli

    newer = older_setup_flight(md, "0.5.1")
    before = md.fake.state(newer)[1]
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    with pytest.raises(setup_cli.SetupError) as refused:
        setup_cli.create_flight(md.real)
    assert str(refused.value) == (  # the approved text, word for word
        "setup bootstrap: the Flight cdc-setup runs release 0.5.1, newer than this client's "
        "release 0.5.0rc2; run bootstrap with a newer client, or delete cdc-setup, then "
        "run bootstrap again"
    )
    assert md.fake.state(newer)[1] == before and len(md.fake.flights_[newer]["versions"]) == 1


COMMIT = "0123456789abcdef0123456789abcdef01234567"


def test_a_commit_pinned_setup_flight_ranks_above_its_versions_release(md, monkeypatch):
    """A Flight pinned to a merged commit bakes that checkout's version (the release it follows):
    a client of that same release would be a downgrade and is refused; a later release updates
    it, saying so."""
    from cdc_flight.deploy import origin, setup_cli

    pinned = older_setup_flight(md, "0.5.0rc1", package=COMMIT)
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc1")
    with pytest.raises(setup_cli.SetupError) as refused:
        setup_cli.create_flight(md.real)
    assert str(refused.value) == (
        "setup bootstrap: the Flight cdc-setup runs commit 0123456789ab (version 0.5.0rc1), "
        "newer than this client's release 0.5.0rc1; run bootstrap with a newer client, or "
        "delete cdc-setup, then run bootstrap again"
    )
    assert len(md.fake.flights_[pinned]["versions"]) == 1
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    printed = io.StringIO()
    assert setup_cli.create_flight(md.real, out=printed) == pinned
    assert printed.getvalue() == (
        "Updated the Flight cdc-setup from commit 0123456789ab (version 0.5.0rc1) to release "
        "0.5.0rc2.\n"
    )
    assert len(md.fake.flights_[pinned]["versions"]) == 2


def test_bootstrap_brings_the_registered_setup_flight_to_its_release_too(md, monkeypatch):
    """A registered Setup Flight goes through the same comparison as one found by name: an older
    one is updated (saying so), a newer one is refused unchanged. Its id is kept, even after a
    rename."""
    from cdc_flight.deploy import origin, setup_cli

    flight = older_setup_flight(md, "0.5.0rc2")
    md.fake.flights_[flight]["summary"]["flight_name"] = "cdc-setup-renamed"
    assert bootstrap_as(md, flight)[0] == 0  # registered
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0")
    printed = io.StringIO()
    assert setup_cli.create_flight(md.real, printed, setup_cli.find_flight(md.real)) == flight
    assert printed.getvalue() == (
        "Updated the Flight cdc-setup from release 0.5.0rc2 to release 0.5.0.\n"
    )
    assert md.fake.state(flight)[1]["requirements_txt"].strip() == "motherduck-cdc-flight==0.5.0"
    assert [f["flight_id"] for f in md.fake.flights(True)] == [flight]
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    with pytest.raises(setup_cli.SetupError, match="runs release 0.5.0, newer than"):
        setup_cli.create_flight(md.real, io.StringIO(), flight)
    assert len(md.fake.flights_[flight]["versions"]) == 2


def test_bootstrap_with_a_registered_id_that_names_no_flight_uses_or_creates_one(md, monkeypatch):
    """The registered Flight was deleted (as a refusal's hint says): bootstrap creates a new one,
    whose bootstrap replaces the row. One another user owns is returned unchanged: its own
    bootstrap refuses this user."""
    from cdc_flight.deploy import origin, setup_cli

    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    made = setup_cli.create_flight(md.real, io.StringIO(), str(uuid.uuid4()))
    assert [f["flight_id"] for f in md.fake.flights(True)] == [made]
    theirs = md.fake.add(setup_flight.NAME, owner="someone-else")
    assert setup_cli.create_flight(md.real, io.StringIO(), theirs) == theirs
    assert len(md.fake.flights_[theirs]["versions"]) == 1


def test_the_cli_refuses_a_setup_flight_whose_release_it_cant_compare(md, monkeypatch):
    from cdc_flight.deploy import origin, setup_cli

    flight = older_setup_flight(md, "0.5.0rc1")
    version = md.fake.flights_[flight]["versions"][-1]
    version["source_code"] = version["source_code"].replace(
        "EXPECTED_VERSION = '0.5.0rc1'", "EXPECTED_VERSION = '0.5.0.dev3'"
    )
    assert "EXPECTED_VERSION = '0.5.0.dev3'" in version["source_code"]
    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    with pytest.raises(setup_cli.SetupError) as refused:
        setup_cli.create_flight(md.real)
    assert str(refused.value) == (  # the approved text, word for word
        "setup bootstrap: can't compare the Flight cdc-setup's release 0.5.0.dev3 with this "
        "client's release 0.5.0rc2, so it wasn't changed; run bootstrap with a client of the "
        "Flight's release, or delete cdc-setup, then run bootstrap again"
    )
    assert len(md.fake.flights_[flight]["versions"]) == 1


def test_the_cli_never_reuses_another_flight_named_cdc_setup(md, monkeypatch):
    from cdc_flight.deploy import origin, setup_cli

    monkeypatch.setattr(origin, "installed_version", lambda: "0.5.0rc2")
    other = md.fake.add(setup_flight.NAME, source_code="print('mine')\n")
    with pytest.raises(setup_cli.SetupError) as refused:
        setup_cli.create_flight(md.real)
    assert str(refused.value) == (  # the approved text, word for word
        "setup bootstrap: the Flight cdc-setup isn't a Setup Flight; rename or delete it, then "
        "run bootstrap again"
    )
    assert md.fake.state(other)[1]["source_code"] == "print('mine')\n"


def test_the_notifiers_deploy_keeps_the_setup_flights_row_and_the_other_way_round(md):
    """Both org-wide Flights register under source '*': each write replaces only its own row."""
    flight = str(uuid.uuid4())
    assert bootstrap_as(md, flight)[0] == 0
    notifier = dict(command="notify", id="n-1", name="cdc-notifier", version=1)
    assert REAL_MD(md.real).register("*", [notifier], "notifier:x", "", OWNER) == "written"
    assert [r[1:3] for r in registry(md)] == [("notify", "n-1"), ("setup", flight)]
    assert REAL_MD(md.real).register("*", [dict(notifier, id="n-2")], "notifier:x", "", OWNER)
    assert [r[1:3] for r in registry(md)] == [("notify", "n-2"), ("setup", flight)]
    other = str(uuid.uuid4())
    assert bootstrap_as(md, other)[0] == 0
    assert [r[1:3] for r in registry(md)] == [("notify", "n-2"), ("setup", other)]


def test_bootstrap_refuses_a_wrong_confirmation_before_creating_anything(md):
    code, out, _ = run(
        dict(CDC_ACTION="bootstrap", CDC_CONFIRM="BOOTSTRAP other", CDC_VISIBILITY="org")
    )
    assert (code, out["status"]) == (2, "refused")
    assert md.shares == [] and md.dives == []


def test_every_action_completes_without_a_driver_and_keeps_names_out_of_cdc_ops(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    probe = Probe()
    code, out, _ = run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"), probe)
    assert (code, out["code"]) == (0, "reach_ok") and probe.calls == [(HOST, 5432)]
    code, out, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    assert (code, out["status"]) == (0, "would"), out
    code, out, _ = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))
    assert (code, out["code"]) == (0, "check_ok"), out
    assert md.runs and "'CDC_CREATE_OBJECTS': 'report'" in md.runs[0][1]
    # The host as a back_to item is refused by position, never echoed.
    code, out, _ = run(dict(CDC_ACTION="status", CDC_SOURCE_ID="shop", CDC_BACK_TO="A",
                            CDC_ITEMS=f"slots,{HOST}"))  # fmt: skip
    assert (code, out["status"]) == (2, "refused") and HOST not in json.dumps(out)
    # "2" is the server step's number in docs/setup.md: the same as "A".
    code, out, _ = run(dict(CDC_ACTION="status", CDC_SOURCE_ID="shop", CDC_BACK_TO="2",
                            CDC_ITEMS="slots"))  # fmt: skip
    assert out["code"] == "back_to_a"
    code, out, _ = run(dict(CDC_ACTION="status"))
    assert out["setups"]["shop"]["failing_items"] == ["slots"]
    text = ops_text(md)
    audits = md.real.execute("SELECT count(*) FROM cdc_ops.main.audit").fetchone()[0]
    # Every run's public record (bootstrap's and draft's two included), except the input refusal
    # (CDC_ITEMS with the host), which is refused before any connection: its result line only.
    assert audits == 8
    for secret in (HOST, DATABASE, USER, "10.20.30.40"):
        assert secret not in text, secret
    # The full record is the owner's: in cdc_deploy.setup_runs only.
    runs = json.dumps(md.real.execute("SELECT result FROM cdc_deploy.main.setup_runs").fetchall())
    assert HOST in runs


def test_check_writes_no_registry_row_so_the_source_isnt_alerted(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    _, _, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    code, out, _ = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))
    assert out["code"] == "check_ok", out
    assert md.real.execute("SELECT count(*) FROM cdc_ops.main.flights").fetchone()[0] == 0
    assert current(md)["preflight_flight_id"]
    assert md.fake.flights_  # the Preflight Flight exists


def test_a_preview_is_spent_once(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    _, _, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    assert run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))[0] == 0
    code, out, _ = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))
    assert (code, out["status"]) == (2, "refused") and "no matching unused preview" in out["detail"]


def test_discard_deletes_the_preflight_flight_and_the_setup_records(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    _, _, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))
    flight = current(md)["preflight_flight_id"]
    code, out, preview = run(dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1",
                                  CDC_CONFIRM="DISCARD shop"))  # fmt: skip
    assert (code, out["status"]) == (0, "would"), out
    assert out["detail"].startswith('Discarding the setup of shop deletes its "Preflight" Flight')
    code, out, _ = run(dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview,
                            CDC_CONFIRM="DISCARD shop"))  # fmt: skip
    assert (code, out["code"]) == (0, "discard_ok"), out
    assert md.deleted == [flight]
    assert current(md) is None
    assert md.real.execute("SELECT count(*) FROM cdc_ops.main.setup").fetchone()[0] == 0
    assert HOST not in ops_text(md)


def test_an_action_before_bootstrap_is_refused(md):
    code, out, _ = run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"))
    assert (code, out["status"]) == (2, "refused") and "bootstrap" in out["detail"]


def test_draft_stores_no_deploy_file_and_a_passing_check_writes_one(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    first = current(md)
    assert first["toml"] is None and first["ca_files"] == {}
    # With no org slug, where to create the secret, never a link with a placeholder in it.
    runs = md.real.execute("SELECT result FROM cdc_deploy.main.setup_runs").fetchall()
    drafted = [json.loads(r[0]) for r in runs if json.loads(r[0]).get("action") == "draft"]
    assert {r["secret_link"] for r in drafted} == {
        "In MotherDuck, open Settings → Secrets → Flights and add a secret named cdc_shop_pg with "
        "one key, PASSWORD: the database role's password."
    }
    assert "<slug>" not in json.dumps(runs)
    _, _, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    code, out, _ = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))
    assert out["code"] == "check_ok", out
    latest = current(md)
    assert latest["draft_sha256"] == out["draft_sha256"] != first["draft_sha256"]
    # The publication's keyed tables only: the refused one is left out.
    assert 'tables = ["public.orders"]' in latest["toml"]
    assert latest["preflight_flight_id"] in md.fake.flights_  # it keeps check's Preflight Flight
    deploy_flights.load_source_text(latest["toml"], {})  # a deployable file


def test_draft_fills_in_the_orgs_region_when_the_answers_dont_give_it(md):
    """No region in the answers: draft uses the org's (md_user_info()'s `region`), stores it with
    the answers and names it in the checklist; an explicit region is kept."""
    from cdc_flight.core.setup import egress

    assert bootstrap(md)[0] == 0
    answers = {k: v for k, v in ANSWERS.items() if k != "region"}
    store_draft(md, answers=answers)
    stored = current(md)
    assert stored["answers"]["region"] == ORG_REGION
    network = next(i for i in stored["checklist"] if i["id"] == "network")["text"]
    assert f"for the region {ORG_REGION}: {', '.join(egress.addresses(ORG_REGION))}." in network
    store_draft(md, answers=ANSWERS)
    assert current(md)["answers"]["region"] == "us-east-1"


@pytest.mark.parametrize("org_region", ["eastus", "uksouth"])
def test_draft_fills_in_an_azure_orgs_region(md, monkeypatch, org_region):
    """An org in an Azure region: draft fills in its region and lists its four addresses."""
    from cdc_flight.core.setup import egress

    monkeypatch.setitem(globals(), "ORG_REGION", org_region)
    assert bootstrap(md)[0] == 0
    store_draft(md, answers={k: v for k, v in ANSWERS.items() if k != "region"})
    stored = current(md)
    assert stored["answers"]["region"] == org_region
    network = next(i for i in stored["checklist"] if i["id"] == "network")["text"]
    addrs = egress.addresses(org_region)
    assert len(addrs) == 4 and f"for the region {org_region}: {', '.join(addrs)}." in network


def test_draft_with_an_unreadable_org_region_says_how_to_find_it(md, monkeypatch):
    """md_user_info() returns a region setup doesn't recognise: no region is stored, and the
    network item says how to find it instead of naming the region "None"."""
    monkeypatch.setitem(globals(), "ORG_REGION", "azure-east-us")
    assert bootstrap(md)[0] == 0
    store_draft(md, answers={k: v for k, v in ANSWERS.items() if k != "region"})
    stored = current(md)
    assert stored["answers"].get("region") is None
    network = next(i for i in stored["checklist"] if i["id"] == "network")["text"]
    assert network.startswith("Setup couldn't read the org's MotherDuck region.")
    assert "None" not in network


def test_the_slug_fills_the_secret_link_and_the_public_record(md):
    assert bootstrap(md)[0] == 0
    store_draft(md, answers=dict(ANSWERS, org_slug="acme"))
    runs = json.dumps(md.real.execute("SELECT result FROM cdc_deploy.main.setup_runs").fetchall())
    assert "/org/acme/settings/secrets?action=create&type=flights&name=cdc_shop_pg" in runs
    body = json.loads(md.real.execute("SELECT body FROM cdc_ops.main.setup").fetchone()[0])
    assert body["org_slug"] == "acme" and body["stop"] == "a_server"
    assert body["ca_label"] == "Amazon RDS"


@pytest.mark.parametrize(
    "answers, field",
    [
        (dict(ANSWERS, host="postgres://u:hunter2@db/x"), "host"),
        (dict(ANSWERS, database="password=hunter2"), "database"),
        (dict(ANSWERS, org_slug="Acme Corp"), "org_slug"),
    ],
)
def test_a_refused_answer_names_the_field_never_the_value(md, answers, field):
    assert bootstrap(md)[0] == 0
    environ = dict(CDC_ACTION="draft", CDC_SOURCE_ID="shop", CDC_ANSWERS=json.dumps(answers))
    code, out, _ = run(dict(environ, CDC_DRY_RUN="1"))
    assert (code, out["code"]) == (2, "answers_refused") and out["detail"].startswith(field)
    assert "hunter2" not in ops_text(md) and "Acme Corp" not in ops_text(md)
    assert current(md) is None


def test_a_self_managed_server_is_refused_with_ca_unknown(md):
    assert bootstrap(md)[0] == 0
    environ = dict(CDC_ACTION="draft", CDC_SOURCE_ID="shop",
                   CDC_ANSWERS=json.dumps(dict(ANSWERS, provider="self_managed")))  # fmt: skip
    code, out, _ = run(dict(environ, CDC_DRY_RUN="1"))
    assert (code, out["code"], out["detail"]) == (2, "ca_unknown", "provider")
    assert out["text"].startswith(f"Setup can't continue for the PostgreSQL server {HOST} of")
    # The refusal writes the source's public setup row; discard removes it.
    assert out["text"].endswith(
        "No Flight was created for this source. To remove its setup records, ask the agent to "
        "discard the setup."
    )
    assert HOST not in ops_text(md)
    assert current(md) is None
    # Discard removes that row, as the text says.
    rows = md.real.execute(
        "SELECT body FROM cdc_ops.main.setup WHERE source_id = 'shop'"
    ).fetchall()
    assert [json.loads(r[0])["code"] for r in rows] == ["ca_unknown"]
    discard = dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_CONFIRM="DISCARD shop")
    _, _, preview = run(dict(discard, CDC_DRY_RUN="1"))
    run(dict(discard, CDC_PREVIEW_ID=preview))
    assert (
        md.real.execute(
            "SELECT count(*) FROM cdc_ops.main.setup WHERE source_id = 'shop'"
        ).fetchone()[0]
        == 0
    )


def test_the_deploy_cli_never_reads_a_file_without_tables(tmp_path):
    """Only the Setup Flight's check passes for_check=True; the deploy CLI's loader (load_source)
    has no way to, and a file key can't turn it on."""
    import inspect

    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy.setup_file import deploy_file_text

    text = deploy_file_text(parse(ANSWERS), org=ORG, package="0.5.0", tables=(), for_check=True)
    assert "tables =" not in text
    src = deploy_flights.load_source_text(text, {}, for_check=True)
    # Its Preflight Flight's CDC_TABLES stays unset ("" is unset; "[]" would be refused), so report
    # mode reports on the publication's tables.
    config = deploy_flights.desired(src, "preflight", {}, "0.5.0").config
    assert config["CDC_TABLES"] == "" and config["CDC_CREATE_OBJECTS"] == "1"
    with pytest.raises(deploy_flights.SourceError, match="preflight.tables"):
        deploy_flights.load_source_text(text, {})
    path = tmp_path / "shop.toml"
    path.write_text(text)
    with pytest.raises(deploy_flights.SourceError, match="preflight.tables"):
        deploy_flights.load_source(path)
    assert "for_check" not in inspect.signature(deploy_flights.load_source).parameters
    keyed = text.replace("[preflight]\n", "[preflight]\nfor_check = true\n")
    with pytest.raises(deploy_flights.SourceError):
        deploy_flights.load_source_text(keyed, {})


def check_once(md):
    _, _, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    return run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))


def discard(md, probe=None):
    environ = dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_CONFIRM="DISCARD shop")
    code, dry, preview = run(dict(environ, CDC_DRY_RUN="1"), probe)
    if dry["status"] != "would":
        return code, dry
    code, out, _ = run(dict(environ, CDC_PREVIEW_ID=preview), probe)
    return code, out


def test_a_check_that_fails_after_creating_the_flight_still_lets_discard_delete_it(md, monkeypatch):
    assert bootstrap(md)[0] == 0
    store_draft(md)

    def broken(con, **k):
        def run_report(flight_id):
            raise RuntimeError("the report run broke")

        return run_report

    monkeypatch.setattr(setup_flight, "make_run_report", broken)
    code, out, _ = check_once(md)
    assert (code, out["status"], out["error"]) == (1, "failed", "RuntimeError")
    flight = out["preflight_flight_id"]
    assert flight and store.current(md.real, "shop")[1] == flight
    code, out = discard(md)
    assert (code, out["code"]) == (0, "discard_ok") and md.deleted == [flight]


def test_the_run_is_recorded_even_when_the_public_write_fails(md, monkeypatch):
    assert bootstrap(md)[0] == 0
    store_draft(md)

    def refuse(*a, **k):
        raise setup_flight.public.PublicValueError("stop is not one of its allowed values")

    monkeypatch.setattr(setup_flight.public, "body", refuse)
    code, out, run_id = run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"))
    assert out["code"] == "reach_ok"
    rows = md.real.execute(
        "SELECT action FROM cdc_deploy.main.setup_runs WHERE run_id = ?", [run_id]
    ).fetchall()
    assert rows == [("reach",)]


def test_every_run_snapshots_cdc_ops_after_its_public_writes(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    md.statements.clear()
    run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"))
    snapshots = [i for i, s in enumerate(md.statements) if s == 'CREATE SNAPSHOT OF "cdc_ops"']
    writes = [i for i, s in enumerate(md.statements) if "cdc_ops" in s and "INSERT" in s]
    assert len(snapshots) == 1 and writes and snapshots[0] > max(writes)


def test_back_to_a_for_a_source_with_no_setup_is_refused_and_writes_nothing(md):
    assert bootstrap(md)[0] == 0
    code, out, _ = run(dict(CDC_ACTION="status", CDC_SOURCE_ID="typo", CDC_BACK_TO="A",
                            CDC_ITEMS="slots"))  # fmt: skip
    assert (code, out["status"]) == (2, "refused")
    assert md.real.execute("SELECT count(*) FROM cdc_ops.main.setup").fetchone()[0] == 0


def test_bootstrap_refuses_when_its_own_flight_cant_be_read(md):
    md.no_self_flight = True
    code, out, _ = run(
        dict(CDC_ACTION="bootstrap", CDC_CONFIRM=f"BOOTSTRAP {ORG}", CDC_VISIBILITY="owner"),
        MOTHERDUCK_FLIGHT_ID=str(uuid.uuid4()),
    )
    assert (code, out["status"]) == (2, "refused") and md.shares == []


def test_bootstrap_for_the_org_names_the_dive_ui_step(md):
    code, out, _ = run(dict(CDC_ACTION="bootstrap", CDC_CONFIRM=f"BOOTSTRAP {ORG}",
                            CDC_VISIBILITY="org"))  # fmt: skip
    assert code == 0 and out["next_steps"] == [setup_flight.ORG_DIVE_STEP]
    assert (
        "ACCESS ORGANIZATION, VISIBILITY DISCOVERABLE"
        in [s for s in md.statements if s.startswith("CREATE SHARE")][0]
    )


def test_a_passing_reach_after_a_passing_check_keeps_the_later_stop(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    assert check_once(md)[1]["code"] == "check_ok"
    run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"))
    body = json.loads(md.real.execute("SELECT body FROM cdc_ops.main.setup").fetchone()[0])
    assert (body["stop"], body["code"]) == ("c_approval", "reach_ok")


def test_discards_dba_lines_are_the_real_statements(md):
    assert bootstrap(md)[0] == 0
    store_draft(md, answers=dict(ANSWERS, role=""))  # the default role, cdc_shop
    check_once(md)
    environ = dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_CONFIRM="DISCARD shop")
    _, dry, _ = run(dict(environ, CDC_DRY_RUN="1"))
    assert not PLACEHOLDER.search(dry["detail"])
    assert 'DROP PUBLICATION IF EXISTS "md_cdc_shop_pub";' in dry["detail"]
    # The shared heartbeat block: this source's rows only, the table only when nothing else uses it.
    assert "md_cdc_heartbeat" in dry["detail"] and "'shop'" in dry["detail"]
    assert "EXECUTE 'DROP ROLE \"cdc_shop\"'" in dry["detail"]
    code, out = discard(md)
    assert not PLACEHOLDER.search(out["detail"]) and "DROP OWNED BY" in out["detail"]


def test_a_named_role_gets_no_drop_lines(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)  # role fixture_role_x9, named by the owner
    code, out = discard(md)
    assert out["code"] == "discard_ok" and "DROP ROLE" not in out["detail"]
    assert "You named that role" in out["detail"]


def test_the_setup_flights_definition_has_no_secret_schedule_or_owner():
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    d = setup_flight.definition("0.5.0", "0.5.0")
    assert (d.command, d.name, d.secrets, d.schedule) == ("setup", "cdc-setup", (), None)
    assert d.config == dict.fromkeys(FLIGHT_CONFIG["setup"], "")
    assert "OWNER" not in d.source_code and d.max_runtime_sec == setup_flight.MAX_RUNTIME_S
    assert d.requirements_txt.strip().endswith("==0.5.0")


def test_a_refused_reach_before_any_draft_releases_the_lease(md):
    assert bootstrap(md)[0] == 0
    for _ in range(2):  # the second run would be "busy" if the first kept the lease
        code, out, _ = run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"))
        assert (code, out["status"]) == (2, "refused") and "no setup draft" in out["detail"]
    assert md.real.execute("SELECT count(*) FROM cdc_deploy.main.setup_leases").fetchone()[0] == 0


def test_a_mistyped_discard_confirmation_releases_the_lease(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    environ = dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1")
    code, out, _ = run(dict(environ, CDC_CONFIRM="DISCARD typo"))
    assert (code, out["status"]) == (2, "refused")
    code, out, _ = run(dict(environ, CDC_CONFIRM="DISCARD shop"))
    assert (code, out["status"]) == (0, "would"), out


def test_a_spent_preview_releases_the_lease(md):
    assert bootstrap(md)[0] == 0
    store_draft(md)
    _, _, preview = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    assert run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))[0] == 0
    code, out, _ = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview))
    assert (code, out["status"]) == (2, "refused")
    code, out, _ = run(dict(CDC_ACTION="check", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1"))
    assert (code, out["status"]) == (0, "would"), out


def test_run_report_reads_the_newest_json_line_by_line_number(tmp_path):
    """The log is read newest line first by line_number, never by the line's text: an older
    report-shaped line (a text that sorts after the newest) doesn't win."""
    con = FakeMDCon(tmp_path, report=dict(status="report", tables=["public.b"]))
    con.log_lines = [json.dumps(dict(status="refused", detail="zzz older"))]
    report = setup_flight.make_run_report(con, wait=5, poll=0)(str(uuid.uuid4()))
    assert report == dict(status="report", tables=["public.b"])
    assert len(con.runs) == 1


@pytest.mark.parametrize(
    "states",
    [
        ["PENDING", "RUNNING"],
        ["STARTING", "RUNNING"],  # a status MotherDuck might add: still running
        ["RUN_STATUS_PENDING", "RUN_STATUS_RUNNING"],  # an older client's prefix
        [None, "RUNNING"],  # a NULL status: none yet, still running
    ],
)
def test_run_report_waits_until_a_terminal_status(tmp_path, states):
    """The log is read only once the run is SUCCEEDED, FAILED or CANCELLED; any other status is
    still running, so an unknown one never reads the log early."""
    con = FakeMDCon(tmp_path, report=dict(status="report", tables=[]))
    con.run_states = list(states)
    report = setup_flight.make_run_report(con, wait=5, poll=0)(str(uuid.uuid4()))
    assert report == dict(status="report", tables=[])
    assert con.run_states == []
    reads = [s for s in con.statements if "MD_GET_FLIGHT_LOGS" in s]
    assert len(reads) == 1


def test_run_report_returns_none_while_an_unknown_status_lasts(tmp_path):
    con = FakeMDCon(tmp_path)
    con.run_states = ["STARTING"] * 1000
    assert setup_flight.make_run_report(con, wait=0.05, poll=0.01)(str(uuid.uuid4())) is None
    assert not any("MD_GET_FLIGHT_LOGS" in s for s in con.statements)


def test_a_read_replicas_discard_lines_are_split_by_host():
    """T12's headings: the slot on the read replica, then the job, publication, heartbeat and role on
    the primary. The unschedule is the guarded block (nothing errors without pg_cron)."""
    from types import SimpleNamespace

    from cdc_flight.core.setup import read_actions
    from cdc_flight.sources.postgres.heartbeat_job import unschedule_sql

    ctx = SimpleNamespace(deploy=Probe())
    draft = dict(answers=dict(mode="replica"))
    _, _, default_role, text = read_actions._dba_lines(ctx, "shop", draft, slot=True)
    lines = text.split("\n")
    assert default_role
    assert lines[0] == (
        "-- On the read replica, as the CDC role or a role with replication (on RDS, rds_replication):"
    )
    assert lines[1].startswith("SELECT pg_drop_replication_slot")
    at = lines.index("-- On the primary, as the admin that ran the setup script:")
    primary = "\n".join(lines[at + 1 :])
    assert primary.startswith(unschedule_sql("shop"))
    assert primary.index('DROP PUBLICATION IF EXISTS "md_cdc_shop_pub";') < primary.index(
        "DROP ROLE"
    )
    # Before preflight, no slot line and no read replica heading.
    _, _, _, early = read_actions._dba_lines(ctx, "shop", draft, slot=False)
    assert early.startswith("-- On the primary, as the admin that ran the setup script:\n")
    # A primary's lines are unchanged: no headings, no job.
    _, _, _, primary_mode = read_actions._dba_lines(ctx, "shop", dict(answers={}), slot=True)
    assert "-- On the" not in primary_mode and "cron" not in primary_mode
