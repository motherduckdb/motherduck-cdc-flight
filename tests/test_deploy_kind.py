"""Deploy by source database type: the deploy file's `source_database_type`, chosen and checked before
anything else, per-type sections and keys, the stub's baked kind, the digest entry, and the refusals
when a source's type would change. The non-PostgreSQL paths run on the test-only kind (kind_fixtures),
given a deploy spec here, so they need no MySQL."""

import dataclasses
import re

import deploy_golden
import pytest
import test_deploy_flights as t
from kind_fixtures import MEMORY, second_kind  # noqa: F401

from cdc_flight.core import kinds
from cdc_flight.core.deploy_spec import DeploySpec
from cdc_flight.deploy import deploy_flights as df

SHA = t.SHA


def _validate(table):
    secret = table.get("secret")
    if not isinstance(secret, str) or not secret:
        raise ValueError("memory.secret is required")
    return {"memory_secret": secret, "memory_key": table.get("key", "DSN")}


def _dsn_env(src, command):
    return f"{src.settings['memory_secret']}_{src.settings['memory_key']}"


MEMORY_SPEC = DeploySpec(
    label="Memory",
    section_keys=frozenset({"secret", "key"}),
    top_level_keys=frozenset(),
    source_commands=(
        "backfill",
        "delete-source",
        "epoch",
        "ingest",
        "preflight",
        "table-membership",
    ),
    destructive=("epoch", "delete-source"),
    validate=_validate,
    config_values=lambda src, command: {"CDC_DSN_ENV": _dsn_env(src, command)},
    owner_values=lambda src, command: {"dsn_env": _dsn_env(src, command)},
    secret_for=lambda src, command: src.settings["memory_secret"],
    dsn_env_for=_dsn_env,
    secret_names=lambda fields: {fields["memory_secret"]},
    extra="memory",
    bake_kind=True,
)


@pytest.fixture
def memory(monkeypatch, second_kind):  # noqa: F811
    """The test-only kind, deployable: its spec above, and every command but epoch's skip."""
    kind = dataclasses.replace(second_kind, deploy=lambda: MEMORY_SPEC)
    monkeypatch.setitem(kinds.KINDS, MEMORY, kind)
    return kind


def file(tmp_path, body, name="shop.toml"):
    path = tmp_path / name
    path.write_text(f'org = "my-org"\nsource = "shop"\npackage = "{SHA}"\n' + body)
    return path


PG = '[postgres]\nsecret = "cdc_pg"\n[preflight]\ntables = ["public.orders"]\n'
MEM = 'source_database_type = "memory"\n[memory]\nsecret = "cdc_mem"\n[preflight]\ntables = ["public.orders"]\n'


def refused(path):
    with pytest.raises(df.SourceError) as exc:
        df.load_source(path)
    return str(exc.value)


# --- the key ---------------------------------------------------------------------------------


def test_without_an_override_postgres_is_the_only_kind():
    """The test kind can't leak: until MySQL's own PR, the registry ships postgres alone."""
    assert set(kinds.KINDS) == {kinds.POSTGRES}


def test_absent_and_an_explicit_postgres_plan_the_same(tmp_path):
    implicit = df.load_source(file(tmp_path, PG, "a.toml"))
    explicit = df.load_source(file(tmp_path, 'source_database_type = "postgres"\n' + PG, "b.toml"))
    assert implicit == explicit and implicit.kind == kinds.POSTGRES
    a = df.plan(None, implicit, deploy_golden.VERSION, mine=[], everyone=[])
    b = df.plan(None, explicit, deploy_golden.VERSION, mine=[], everyone=[])
    assert df.digest("my-org", a, kind=implicit.kind) == df.digest("my-org", b)


def test_an_unsupported_or_malformed_type_is_refused_first(tmp_path):
    assert refused(file(tmp_path, 'source_database_type = "mysql"\n' + PG)) == (
        "source_database_type: unsupported source database type 'mysql'; this build supports: postgres"
    )
    assert refused(file(tmp_path, "source_database_type = 3\n" + PG)) == (
        'source_database_type must be a string, such as "postgres"'
    )


def test_a_source_table_beside_the_source_id_is_invalid_toml(tmp_path):
    """The first design's `[source] kind`: TOML refuses a key that's both a string and a table."""
    message = refused(file(tmp_path, '[source]\nkind = "postgres"\n' + PG))
    assert message.startswith("not valid TOML:") and "Cannot overwrite a value" in message


# --- another type's keys -----------------------------------------------------------------------


def test_another_types_section_or_key_is_refused_with_what_to_change(tmp_path, memory):
    assert refused(file(tmp_path, PG + '[memory]\nsecret = "cdc_mem"\n')) == (
        '[memory] needs source_database_type = "memory"'
    )
    assert refused(file(tmp_path, MEM + '[postgres]\nsecret = "cdc_pg"\n')) == (
        '[postgres] is for PostgreSQL sources, but this file\'s source_database_type is "memory": '
        "move the connection settings to [memory]"
    )
    assert refused(file(tmp_path, 'pg_ca = "rds-global"\n' + MEM)) == (
        'pg_ca is a PostgreSQL setting, but this file\'s source_database_type is "memory": set '
        "[memory] ca or ca_file instead"
    )


def test_a_flight_the_type_lacks_is_refused(tmp_path, monkeypatch, memory):
    smaller = dataclasses.replace(memory, commands=memory.commands - {"quarantine"})
    monkeypatch.setitem(kinds.KINDS, MEMORY, smaller)
    assert refused(file(tmp_path, MEM + '[flights.quarantine]\nname = "q"\n')) == (
        "[flights.quarantine]: quarantine isn't a Flight for Memory sources"
    )
    src = df.load_source(file(tmp_path, MEM, "ok.toml"))
    steps = df.plan(None, src, deploy_golden.VERSION, mine=[], everyone=[])
    assert "quarantine" not in {s.command for s in steps}  # no step at all


# --- a non-PostgreSQL type's stubs, requirements and digest -----------------------------------


def test_every_stub_bakes_the_type_and_installs_its_extra(tmp_path, memory):
    src = df.load_source(file(tmp_path, MEM))
    assert src.kind == MEMORY and src.secret_for("ingest") == "cdc_mem"
    for command in src.commands():
        d = df.desired(src, command, {}, deploy_golden.VERSION)
        assert "SOURCE_KIND = 'memory'\n" in d.source_code
        assert "from cdc_flight.core import kinds\n\nkinds.bake(SOURCE_KIND)\n" in d.source_code
        assert df.deployed_kind(d.source_code) == MEMORY
        assert "[memory]" in d.requirements_txt
        if command in MEMORY_SPEC.source_commands:
            assert "cdc_mem" in d.secrets


def test_only_a_non_postgres_type_enters_the_digest(tmp_path, memory):
    src = df.load_source(file(tmp_path, MEM))
    steps = df.plan(None, src, deploy_golden.VERSION, mine=[], everyone=[])
    assert df.digest("my-org", steps, kind=MEMORY) != df.digest("my-org", steps)
    assert df.digest("my-org", steps, kind=kinds.POSTGRES) == df.digest("my-org", steps)


# --- a source never changes type ---------------------------------------------------------------


@pytest.mark.parametrize("adopt", [False, True])
def test_deployed_postgres_flights_refuse_a_new_type(tmp_path, memory, adopt):
    md, _ = deploy_golden.seeded(deploy_golden.load_variant(t.ROOT, "example"))
    src = df.load_source(file(tmp_path, MEM))
    steps = df.plan(md, src, deploy_golden.VERSION, adopt=adopt)
    refusals = {s.command: s.reason for s in steps if s.action == "REFUSE"}
    assert set(refusals) == set(src.commands())
    assert set(refusals.values()) == {
        'this source\'s Flights were deployed for source_database_type "postgres", but the file says '
        '"memory": a source\'s database type never changes. To switch, deploy it under a new source '
        "id; delete-source removes the old one."
    }


def test_a_store_of_another_type_refuses_and_an_unreadable_one_fails_closed(tmp_path, memory):
    src = df.load_source(file(tmp_path, MEM))
    md = t.FakeMD()
    md.stored_kind = None  # a PostgreSQL store (NULL source_kind)
    with pytest.raises(SystemExit) as exc:
        df.plan(md, src, deploy_golden.VERSION)
    assert str(exc.value) == (
        'refused: source shop\'s store holds a "postgres" source, but the file says '
        'source_database_type "memory": a source\'s database type never changes; nothing was changed'
    )
    md.stored_kind = RuntimeError("catalog down")
    with pytest.raises(SystemExit) as exc:
        df.plan(md, src, deploy_golden.VERSION)
    assert str(exc.value) == (
        "refused: couldn't read the database type of source shop's store (RuntimeError); retry"
    )
    md.stored_kind = MEMORY  # its own type: planned
    assert {s.action for s in df.plan(md, src, deploy_golden.VERSION)} == {"create"}


# --- owners only ever see source_database_type ------------------------------------------------


def test_no_owner_facing_text_names_the_internal_source_kind(tmp_path, memory, capsys):
    constants = [v for k, v in vars(df).items() if k.isupper() and isinstance(v, str)]
    assert all("source_kind" not in text for text in constants)
    md = t.FakeMD(secrets=("cdc_mem",))
    df.main([str(file(tmp_path, MEM))], md=md, version=deploy_golden.VERSION)
    out = capsys.readouterr().out
    assert "source database type memory:" in out
    assert "source_kind" not in out
    assert re.search(r"^plan digest: \w+$", out, re.M)


class _Cursor:
    def __init__(self, rows, names):
        self._rows, self.description = rows, [(n,) for n in names]

    def fetchall(self):
        return self._rows


class _Con:
    """md_all_databases lists the store, duckdb_tables has its protocol_v2, and protocol_v2 has
    `rows` (a broken store when empty)."""

    def __init__(self, rows):
        self.rows = rows

    def execute(self, sql, params=()):
        if "md_all_databases" in sql or "duckdb_tables" in sql:
            return _Cursor([(1,)], ["x"])
        if "protocol_v2" in sql:
            return _Cursor(self.rows, ["kind"])
        return _Cursor([], [])


def test_a_store_without_its_protocol_row_fails_closed_not_open(tmp_path, memory):
    """A protocol_v2 table without its row is a broken store, never "no store": the plan refuses."""
    assert df.MD(_Con([(None,)])).store_kind("shop") is None  # a PostgreSQL store
    with pytest.raises(LookupError):
        df.MD(_Con([])).store_kind("shop")
    src = df.load_source(file(tmp_path, MEM))
    md = t.FakeMD()
    md.store_kind = df.MD(_Con([])).store_kind
    with pytest.raises(SystemExit) as exc:
        df.plan(md, src, deploy_golden.VERSION)
    assert str(exc.value) == (
        "refused: couldn't read the database type of source shop's store (LookupError); retry"
    )
