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

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = (ROOT / "docs/deploy_flights.example.toml").read_text()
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
    full=dict(rehearsal=None, tables=[], client_addr="10.20.30.40"),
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
        self.secrets = {"cdc_pg"}
        self.report = report
        self.statements = []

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
        if "MD_GET_FLIGHT(" in sql:
            return Result([(OWNER,)] if "owner_name FROM" in sql and "flight_name" not in sql
                          else [("cdc-shop-preflight", OWNER, "ACTIVE")])  # fmt: skip
        if "MD_RUN_FLIGHT" in sql:
            run = str(uuid.uuid4())
            self.runs.append((params, sql))
            return Result([(run,)])
        if "MD_GET_FLIGHT_RUN" in sql:
            return Result([("SUCCEEDED",)])
        if "MD_GET_FLIGHT_LOGS" in sql:
            return Result([("starting",), (json.dumps(self.report),)])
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


class Probe:
    def __init__(self, code="reach_ok"):
        self.code, self.calls = code, []

    def tls_probe(self, host, port, ca_pem=None):
        self.calls.append((host, port))
        ok = self.code == "reach_ok"
        return dict(
            tcp=True, tls=ok or self.code == "reach_name_mismatch", name_match=ok, code=self.code
        )


@pytest.fixture
def md(tmp_path, monkeypatch):
    con = FakeMDCon(tmp_path)
    fake = FakeMD(org=ORG, user=OWNER, secrets=("cdc_pg",))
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


def run(env, probe=None):
    environ = {"MOTHERDUCK_FLIGHT_RUN_ID": str(uuid.uuid4()), **env}
    out = io.StringIO()
    with redirect_stdout(out):
        code = setup_flight.main(environ, adapter=probe or Probe())
    return code, json.loads(out.getvalue().splitlines()[-1]), environ["MOTHERDUCK_FLIGHT_RUN_ID"]


def bootstrap(md):
    return run(dict(CDC_ACTION="bootstrap", CDC_CONFIRM=f"BOOTSTRAP {ORG}", CDC_VISIBILITY="owner"))


def store_draft(md, source="shop"):
    """A draft as the draft action will store it (PR 1's generators): the answers hold the host,
    database and user; the deploy file is the example's."""
    answers = dict(provider="rds", host=HOST, port=5432, database=DATABASE, role=USER,
                   source_id=source, region="us-east-1", secret="cdc_pg")  # fmt: skip
    return store.add_draft(
        md.real, source, OWNER, answers=answers, toml=EXAMPLE, ca_files={},
        script=f"-- for {HOST}/{DATABASE} as {USER}", checklist=[{"id": "wal_level", "text": HOST}],
    )[0]  # fmt: skip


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
    code, out, _ = run(dict(CDC_ACTION="status", CDC_SOURCE_ID="shop", CDC_BACK_TO="A",
                            CDC_ITEMS="slots"))  # fmt: skip
    assert out["code"] == "back_to_a"
    code, out, _ = run(dict(CDC_ACTION="status"))
    assert out["setups"]["shop"]["failing_items"] == ["slots"]
    text = ops_text(md)
    audits = md.real.execute("SELECT count(*) FROM cdc_ops.main.audit").fetchone()[0]
    # Every run's public record, bootstrap's included, except the input refusal (CDC_ITEMS with
    # the host), which is refused before any connection and leaves its result line only.
    assert audits == 6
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
    assert store.latest_draft(md.real, "shop")["preflight_flight_id"]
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
    flight = store.latest_draft(md.real, "shop")["preflight_flight_id"]
    code, out, preview = run(dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_DRY_RUN="1",
                                  CDC_CONFIRM="DISCARD shop"))  # fmt: skip
    assert (code, out["status"]) == (0, "would"), out
    assert out["detail"].startswith('Discarding the setup of shop deletes its "Preflight" Flight')
    code, out, _ = run(dict(CDC_ACTION="discard", CDC_SOURCE_ID="shop", CDC_PREVIEW_ID=preview,
                            CDC_CONFIRM="DISCARD shop"))  # fmt: skip
    assert (code, out["code"]) == (0, "discard_ok"), out
    assert md.deleted == [flight]
    assert store.latest_draft(md.real, "shop") is None
    assert md.real.execute("SELECT count(*) FROM cdc_ops.main.setup").fetchone()[0] == 0
    assert HOST not in ops_text(md)


def test_an_action_before_bootstrap_is_refused(md):
    code, out, _ = run(dict(CDC_ACTION="reach", CDC_SOURCE_ID="shop"))
    assert (code, out["status"]) == (2, "refused") and "bootstrap" in out["detail"]
