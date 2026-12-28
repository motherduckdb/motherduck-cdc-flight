"""The source inventory (deploy/source_inventory.py): the real deploy_flights.MD and
deploy_store.Store over a local DuckDB that stands in for MotherDuck, behind a connection
that refuses anything but one SELECT of allow-listed MD_* functions. The Flights, registry
and saved files are what a real deploy_flights apply produced."""

import copy
import dataclasses
import logging
import re
import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402
from deploy_golden import _host_key  # noqa: E402

from cdc_flight import ops_schema  # noqa: E402
from cdc_flight.core.ops import releases  # noqa: E402
from cdc_flight.deploy import deploy_flights as df  # noqa: E402
from cdc_flight.deploy import deploy_store, inspection, manifest, support  # noqa: E402
from cdc_flight.deploy import source_inventory as si  # noqa: E402

HOST_KEY = _host_key()

PIN, TARGET = "0.0.1", "0.0.2"
ORG = "my-org"
# The only MotherDuck functions an inventory may call.
READS = {
    "md_user_info",
    "md_list_flights",
    "md_get_flight",
    "md_get_flight_version",
    "md_list_flight_grantees",
    "md_all_databases",
}

MD_FAKES = """
CREATE TABLE fake_flights (id UUID, flight_name VARCHAR, owner_name VARCHAR,
    current_version INTEGER, schedule_cron VARCHAR, schedule_status VARCHAR, status VARCHAR,
    source_code VARCHAR, requirements_txt VARCHAR, config MAP(VARCHAR, VARCHAR),
    flight_secret_names VARCHAR[], instance_type VARCHAR, max_runtime_sec INTEGER,
    metadata MAP(VARCHAR, VARCHAR), access_token_name VARCHAR, grantees INTEGER);
CREATE MACRO md_user_info() AS TABLE SELECT 'my-org' AS org_name, 'owner' AS username;
CREATE MACRO md_list_flights("LIMIT" := NULL, "OFFSET" := NULL, owner_only := NULL) AS TABLE
    SELECT id AS flight_id, flight_name, owner_name FROM fake_flights
    WHERE NOT owner_only OR owner_name = 'owner';
CREATE MACRO md_get_flight(flight_id := NULL) AS TABLE
    SELECT flight_name, current_version, schedule_cron, schedule_status, status, owner_name
    FROM fake_flights WHERE id = flight_id;
CREATE MACRO md_get_flight_version(flight_id := NULL, version_number := NULL) AS TABLE
    SELECT source_code, requirements_txt, config, flight_secret_names, instance_type,
        max_runtime_sec, metadata, access_token_name
    FROM fake_flights WHERE id = flight_id AND current_version = version_number;
CREATE MACRO md_list_flight_grantees(flight_id) AS TABLE
    SELECT unnest(range(f.grantees)) AS n FROM fake_flights f WHERE f.id = flight_id;
CREATE MACRO md_all_databases() AS TABLE SELECT database_name AS alias FROM duckdb_databases();
"""


class Guard:
    """A connection that fails any write: one SELECT only, MD_* functions from READS only."""

    def __init__(self, con):
        self.con, self.statements = con, []

    def execute(self, sql, params=()):
        attach = re.fullmatch(r"ATTACH IF NOT EXISTS 'md:(\w+)' AS \"\w+\"", sql)
        if attach:  # a no-op on an attached database; never forwarded, never md:
            names = self.con.execute("SELECT database_name FROM duckdb_databases()").fetchall()
            assert (attach[1],) in names, "an inventory attached a database"
            return None
        self.statements.append(sql)
        found = duckdb.extract_statements(sql)
        if len(found) != 1 or found[0].type != duckdb.StatementType.SELECT:
            raise AssertionError(f"not a read: {sql}")
        for name in re.findall(r"\b(md_\w+)\s*\(", sql, re.I):
            if name.lower() not in READS:
                raise AssertionError(f"not an allowed function: {name}")
        # DuckDB has no Flights secret type to create one in.
        sql = sql.replace("duckdb_secrets()", "fake_secrets")
        return self.con.execute(sql, list(params))


class World:
    """Sources deployed by the real deploy code into a FakeMD, then copied into DuckDB."""

    def __init__(self, tmp_path):
        tmp_path.mkdir(exist_ok=True)
        self.tmp_path = tmp_path
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone='UTC'")
        for name in ("cdc_ops", "cdc_deploy", "cdc_internal"):
            self.con.execute(f"ATTACH ':memory:' AS {name}")
        self.con.execute(MD_FAKES)
        self.con.execute("CREATE TABLE fake_secrets AS SELECT 'cdc_pg' AS name, 'flights' AS type")
        for ddl in (ops_schema.FLIGHTS, ops_schema.DELETED_SOURCES, ops_schema.ALERT_SETTINGS):
            for table, columns in ddl.items():
                self.con.execute(f"CREATE TABLE cdc_ops.main.{table} ({columns})")
        self.con.execute("CREATE TABLE cdc_ops.main.ingest_status (source_id VARCHAR, lifecycle VARCHAR)")  # fmt: skip
        self.fake = t.FakeMD(secrets=("cdc_pg",))
        self.store = deploy_store.Store(self.con)

    def path(self, source, **replace):
        replace.setdefault('source = "shop"', f'source = "{source}"')
        replace.setdefault(f'package = "{t.SHA}"', f'package = "{PIN}"')
        return t.source_file(self.tmp_path, name=f"{source}.toml", **replace)

    def deploy(self, source, save=True, **replace):
        """Apply the source's file, then copy its Flights, registry rows and saved file."""
        src = df.load_source(self.path(source, **replace))
        plan = df.run(self.fake, src, PIN)
        df.run(self.fake, src, PIN, apply=True, expect=plan.summary["digest"])
        _, rows, _, version = self.fake.registered[-1]
        for row in rows:
            self.con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name, "
                "flight_version, package, package_version, written_by, schedule, "
                "max_runtime_sec) VALUES (?, ?, ?, ?, ?, ?, ?, 'owner', ?, ?)",
                [source, row["command"], row["id"], row["name"], row["version"], src.package,
                 version, row["schedule"], row["max_runtime_sec"]],
            )  # fmt: skip
        for rule, threshold, enabled, muted_until in self.fake.alerts:
            self.con.execute(
                "INSERT INTO cdc_ops.main.alert_settings (source_id, rule, threshold, enabled, "
                "muted_until) VALUES (?, ?, ?, ?, ?)",
                [source, rule, threshold, enabled, muted_until],
            )
        if save:
            self.store.store(source, src.org, src.text, src.ca_files, "d", src.package, version, "owner")  # fmt: skip
        self.sync()
        return src

    def sync(self):
        self.con.execute("DELETE FROM fake_flights")
        for fid, flight in self.fake.flights_.items():
            s, v = flight["summary"], flight["versions"][-1]
            self.con.execute(
                "INSERT INTO fake_flights VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [fid, s["flight_name"], s["owner_name"], s["current_version"], s["schedule_cron"],
                 s.get("schedule_status"), s["status"], v["source_code"], v["requirements_txt"],
                 v["config"], v["flight_secret_names"], v["instance_type"], v["max_runtime_sec"],
                 v["metadata"], v.get("access_token_name"), self.fake.grants.get(fid, 0)],
            )  # fmt: skip

    def id(self, source, command):
        return self.fake.by_name(f"cdc-{source}-{command}")

    def inventory(self, sources=("shop", "billing"), **kw):
        guard = Guard(self.con)
        found = si.inventory(
            df.MD(guard), deploy_store.Store(guard), list(sources), org=ORG, target=TARGET, **kw
        )
        return {s.source: s for s in found.sources}, found


@pytest.fixture(autouse=True)
def deployable(monkeypatch):
    """The fixtures' pins are releases this tool deploys, as its own is in life."""
    for version in (PIN, TARGET):
        monkeypatch.setitem(support.TIERS, version, support.DEPLOY)


@pytest.fixture
def world(tmp_path):
    w = World(tmp_path)
    yield w
    w.con.close()


def codes(source):
    return sorted({p.code for p in source.problems})


def details(source, command=None):
    return [p.detail for p in source.problems if command in (None, p.command)]


ENABLED = {"enabled = false": "enabled = true"}


# --- read only ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM MD_UPDATE_FLIGHT(flight_id := 'x')",
        "SELECT * FROM MD_CREATE_FLIGHT(name := 'x')",
        "SELECT * FROM MD_RUN_FLIGHT(flight_id := 'x')",
        "SELECT * FROM MD_DELETE_FLIGHT(flight_id := 'x')",
        "DELETE FROM cdc_ops.main.flights",
        "SELECT 1; DELETE FROM cdc_ops.main.flights",
    ],
)
def test_the_guard_fails_a_write(world, sql):
    with pytest.raises(AssertionError):
        Guard(world.con).execute(sql)


def test_the_guard_fails_the_store_and_registry_writes(world):
    guard = Guard(world.con)
    for call in (
        lambda: deploy_store.Store(guard).ensure(),
        lambda: df.MD(guard).register("shop", [], "p", "v", "owner"),
    ):
        with pytest.raises(AssertionError):
            call()


# --- two sources ----------------------------------------------------------------------------


def test_two_clean_sources_are_rebuilt_with_only_the_pin_changed(world):
    world.deploy("shop")
    world.deploy("billing", **ENABLED)
    found, whole = world.inventory()
    for name, source in found.items():
        assert (source.state, source.deleted, source.problems) == (inspection.PRESENT, False, ())
        assert (source.revision, source.package) == (1, PIN)
        assert source.desired.package == TARGET and source.desired.source == name
        saved = world.store.latest(name).toml
        assert source.desired.text == saved.replace(f'"{PIN}"', f'"{TARGET}"')
        assert [f.live for f in source.flights] == [inspection.PRESENT] * len(source.registered)
    assert whole.unselected == () and not found["shop"].blocked


def test_an_unselected_source_is_listed_and_never_inventoried(world):
    world.deploy("shop")
    world.deploy("billing")
    found, whole = world.inventory(sources=["shop"])
    assert list(found) == ["shop"] and whole.unselected == ("billing",)


def test_a_source_nothing_knows_is_absent(world):
    world.deploy("shop")
    found, _ = world.inventory(sources=["nobody"])
    assert found["nobody"].state == inspection.ABSENT
    assert codes(found["nobody"]) == [si.NO_REVISION]


# --- deleted --------------------------------------------------------------------------------


@pytest.mark.parametrize("how", ["tombstone", "ingest status", "store lifecycle"])
def test_a_deleted_source_is_never_rebuilt_from_its_revision(world, how):
    world.deploy("shop")
    if how == "tombstone":
        world.con.execute("INSERT INTO cdc_ops.main.deleted_sources (source_id) VALUES ('shop')")
    elif how == "ingest status":
        world.con.execute(
            "INSERT INTO cdc_ops.main.ingest_status VALUES ('shop', 'deleting_or_deleted')"
        )
    else:  # the store reads deleted before the tombstone is written
        world.con.execute("CREATE SCHEMA cdc_internal.shop")
        world.con.execute("CREATE TABLE cdc_internal.shop.source (id INTEGER, lifecycle VARCHAR)")
        world.con.execute("INSERT INTO cdc_internal.shop.source VALUES (1, 'deleted')")
    source = world.inventory()[0]["shop"]
    assert source.deleted is True and source.desired is None and source.revision is None
    assert codes(source) == [si.DELETED]


def test_a_deleted_sources_schedules_that_delete_source_turned_off_are_not_drift(world):
    world.deploy("shop", **ENABLED)
    world.fake.flights_[world.id("shop", "ingest")]["summary"]["schedule_status"] = "DISABLED"
    world.sync()
    world.con.execute("INSERT INTO cdc_ops.main.deleted_sources (source_id) VALUES ('shop')")
    assert codes(world.inventory()[0]["shop"]) == [si.DELETED]


def test_a_failed_deletion_read_is_unknown_and_rebuilds_nothing(world):
    world.deploy("shop")
    world.con.execute("DROP TABLE cdc_ops.main.ingest_status")
    world.con.execute("CREATE TABLE cdc_ops.main.ingest_status (nothing INTEGER)")
    source = world.inventory()[0]["shop"]
    assert source.deleted is None and source.desired is None and source.blocked
    assert any("can't read the ingest status" in d for d in details(source))


# --- drift ----------------------------------------------------------------------------------


def test_a_manually_disabled_ingest_schedule_blocks_and_stays_disabled(world):
    world.deploy("shop", **ENABLED)
    flight = world.fake.flights_[world.id("shop", "ingest")]
    flight["summary"]["schedule_status"] = "DISABLED"
    world.sync()
    source = world.inventory()[0]["shop"]
    assert [(p.code, p.command, p.detail, p.fields) for p in source.problems] == [
        (si.DRIFT, "ingest", "differs from the registry", ("schedule",)),
        (si.DRIFT, "ingest", "differs from the saved file", ("schedule",)),
    ]
    assert flight["summary"]["schedule_status"] == "DISABLED"


def fields(source, code, command=None):
    return [f for p in source.problems if p.code == code and command in (None, p.command)
            for f in p.fields]  # fmt: skip


def test_a_change_since_the_last_recorded_deploy_blocks(world):
    world.deploy("shop")
    flight = world.fake.flights_[world.id("shop", "apply")]
    flight["summary"]["current_version"] += 1
    world.sync()
    source = world.inventory()[0]["shop"]
    assert [(p.code, p.command, p.fields) for p in source.problems] == [
        (si.UNRECORDED, "apply", ())
    ]


def test_an_interrupted_upgrade_is_one_unrecorded_change_carrying_the_live_pin(world):
    """Flights updated to the target, nothing recorded: the saved file and registry are old."""
    world.deploy("shop")
    for flight in world.fake.flights_.values():
        flight["versions"][-1]["requirements_txt"] = f"motherduck-cdc-flight=={TARGET}\n"
        flight["summary"]["current_version"] += 1
    world.sync()
    source = world.inventory()[0]["shop"]
    assert codes(source) == [si.UNRECORDED]
    assert all(p.fields == ("package",) for p in source.problems)
    assert {f.package for f in source.flights} == {TARGET}
    assert {f.version for f in source.flights} == {2}


def test_an_unrecorded_edit_holds_its_differences_and_not_the_schedule(world):
    world.deploy("shop", **ENABLED)
    flight = world.fake.flights_[world.id("shop", "ingest")]
    flight["versions"][-1]["max_runtime_sec"] += 60
    flight["summary"]["current_version"] += 1
    flight["summary"]["schedule_status"] = "DISABLED"
    world.sync()
    source = world.inventory()[0]["shop"]
    assert codes(source) == [si.DRIFT, si.UNRECORDED]
    assert fields(source, si.UNRECORDED) == ["max_runtime_sec"]
    assert set(fields(source, si.DRIFT)) == {"schedule"}


def test_status_rename_and_grantees_block(world):
    world.deploy("shop")
    world.fake.flights_[world.id("shop", "preflight")]["summary"]["status"] = "DELETED"
    world.fake.grants[world.id("shop", "apply")] = 1
    backfill = world.id("shop", "backfill")
    world.fake.flights_[backfill]["summary"]["flight_name"] = "someone-renamed-it"
    world.sync()
    source = world.inventory()[0]["shop"]
    assert fields(source, si.DRIFT, "preflight") == ["status"]
    assert fields(source, si.DRIFT, "apply") == ["grantees"]
    assert fields(source, si.DRIFT, "backfill") == ["name"]


def test_a_stale_saved_file_is_caught_against_the_live_flights(world):
    """The registry and the Flights are a later apply's (deletes = soft); the saved revision
    is the older file (an apply that stored none, or lost the race)."""
    old = world.path("shop").read_text()
    world.deploy("shop", save=False, **{"[logs]": '[apply]\ndeletes = "soft"\n[logs]'})
    world.store.store("shop", ORG, old, {}, "d", PIN, PIN, "owner")
    source = world.inventory()[0]["shop"]
    assert "DELETES" in fields(source, si.DRIFT, "apply")


def test_a_stale_config_value_is_caught(world):
    old = world.path("shop").read_text()
    world.deploy("shop", save=False, **{'"public.orders", ': ""})
    world.store.store("shop", ORG, old, {}, "d", PIN, PIN, "owner")
    source = world.inventory()[0]["shop"]
    assert "config CDC_TABLES" in fields(source, si.DRIFT, "preflight")


ALERTS = {
    "[logs]": "[alerts]\nmuted_until = 2027-01-01T00:00:00Z\n"
    "[alerts.ingest_absent]\nthreshold = 9999\n[logs]"
}


def test_matching_alert_settings_are_clean(world):
    world.deploy("shop", **ALERTS)
    assert world.inventory()[0]["shop"].problems == ()


def test_a_saved_file_that_would_reset_alert_settings_blocks(world):
    old = world.path("shop").read_text()
    world.deploy("shop", save=False, **ALERTS)
    world.store.store("shop", ORG, old, {}, "d", PIN, PIN, "owner")
    source = world.inventory()[0]["shop"]
    assert fields(source, si.DRIFT) == ["alerts"] and source.blocked


def test_unreadable_alert_settings_block(world):
    world.deploy("shop")
    world.con.execute("DROP TABLE cdc_ops.main.alert_settings")
    world.con.execute("CREATE TABLE cdc_ops.main.alert_settings (source_id VARCHAR)")
    source = world.inventory()[0]["shop"]
    assert any("can't read the alert settings" in d for d in details(source))


def test_an_opted_out_commands_leftover_flight_is_noted_and_never_blocks(world):
    world.deploy("shop")
    world.con.execute("DELETE FROM cdc_ops.main.flights")
    world.con.execute("DELETE FROM cdc_deploy.main.deploy_files")
    world.deploy("shop", **{"[destructive]\nenabled = true": "[destructive]\nenabled = false"})
    source = world.inventory()[0]["shop"]
    assert {(p.code, p.command, p.blocks) for p in source.problems} == {
        (si.OPTED_OUT, "epoch", False),
        (si.OPTED_OUT, "delete-source", False),
    }
    assert not source.blocked


def test_a_registry_row_without_a_version_is_unknown(world):
    world.deploy("shop")
    world.con.execute("UPDATE cdc_ops.main.flights SET flight_version = NULL")
    source = world.inventory()[0]["shop"]
    assert si.UNREADABLE in codes(source) and source.blocked


# --- Flights that are missing, someone else's, or unknown ------------------------------------


def test_a_deleted_flight_is_missing_and_someone_elses_is_inaccessible(world):
    world.deploy("shop")
    del world.fake.flights_[world.id("shop", "apply")]
    world.fake.flights_[world.id("shop", "backfill")]["summary"]["owner_name"] = "other"
    world.sync()
    source = world.inventory()[0]["shop"]
    live = {f.command: f.live for f in source.flights}
    assert live["apply"] == inspection.ABSENT and live["backfill"] == "inaccessible"
    assert si.MISSING in codes(source) and si.INACCESSIBLE in codes(source)


def test_a_flight_deployed_by_another_user_and_not_found_is_inaccessible(world):
    world.deploy("shop")
    del world.fake.flights_[world.id("shop", "apply")]
    world.con.execute("UPDATE cdc_ops.main.flights SET written_by = 'other'")
    world.sync()
    source = world.inventory()[0]["shop"]
    assert {f.command: f.live for f in source.flights}["apply"] == "inaccessible"
    assert si.MISSING not in codes(source)


def test_a_failed_listing_is_unknown_never_absent(world, monkeypatch):
    world.deploy("shop")

    def partial(self, owner_only):
        raise SystemExit("refused: can't list every Flight in one page")

    monkeypatch.setattr(df.MD, "flights", partial)
    found, whole = world.inventory(sources=["shop", "nobody"])
    assert found["shop"].state == inspection.PRESENT and found["shop"].blocked
    assert found["nobody"].state == inspection.UNKNOWN
    assert not {si.MISSING, si.UNREGISTERED} & set(codes(found["shop"]))
    assert any("can't list the Flights (SystemExit)" in p.detail for p in whole.problems)


def test_a_failed_listing_never_says_a_flight_is_missing(world, monkeypatch):
    world.deploy("shop")
    world.con.execute("DELETE FROM cdc_ops.main.flights")
    monkeypatch.setattr(df.MD, "flights", lambda self, owner_only: 1 / 0)
    source = world.inventory(sources=["shop"])[0]["shop"]
    assert si.MISSING not in codes(source) and source.blocked


def test_a_failed_registry_read_blocks_every_source(world, monkeypatch):
    world.deploy("shop")

    def broken(self, database="cdc_ops"):
        raise RuntimeError("boom: md:secret_host")

    monkeypatch.setattr(df.MD, "flight_registry", broken)
    found, _ = world.inventory()
    for source in found.values():
        assert source.blocked and "secret_host" not in repr(source)
        assert not {si.MISSING, si.UNREGISTERED} & set(codes(source))
        assert [f.registered for f in source.flights] == [None] * len(source.flights)


def test_a_failed_revision_listing_is_unknown(world, monkeypatch):
    world.deploy("shop")

    def broken(self):
        raise RuntimeError("boom")

    monkeypatch.setattr(deploy_store.Store, "sources", broken)
    found, _ = world.inventory(sources=["nobody"])
    assert found["nobody"].state == inspection.UNKNOWN and found["nobody"].blocked


def test_a_saved_file_that_cant_be_read_is_unknown_not_absent(world, monkeypatch):
    world.deploy("shop")
    world.con.execute("DELETE FROM cdc_ops.main.flights")
    world.fake.flights_.clear()
    world.sync()

    def broken(self, source):
        raise RuntimeError("boom")

    monkeypatch.setattr(deploy_store.Store, "latest", broken)
    found, _ = world.inventory(sources=["shop"])
    assert found["shop"].state == inspection.UNKNOWN and found["shop"].blocked
    assert si.MISSING not in codes(found["shop"])


def test_an_override_with_an_unreadable_listing_is_unknown(world, monkeypatch):
    world.deploy("shop", save=False)
    monkeypatch.setattr(deploy_store.Store, "sources", lambda self: 1 / 0)
    found, _ = world.inventory(sources=["shop"], overrides={"shop": world.path("shop")})
    assert "can't tell whether a file is saved" in details(found["shop"])
    assert si.CONFLICTING not in codes(found["shop"])


def test_no_saved_file_database_leaves_no_revision(world, monkeypatch):
    world.deploy("shop")
    monkeypatch.setattr(deploy_store.Store, "attach", lambda self: False)
    source = world.inventory()[0]["shop"]
    assert source.revision is None and source.desired is None and codes(source) == [si.NO_REVISION]


# --- duplicates and conflicts ----------------------------------------------------------------


def test_a_second_flight_of_one_name_and_an_unregistered_one_are_each_reported(world):
    world.deploy("shop")
    original = world.fake.flights_[world.id("shop", "apply")]
    world.fake.add("cdc-shop-apply", **original["versions"][-1])
    world.sync()
    source = world.inventory()[0]["shop"]
    assert si.DUPLICATE in codes(source) and si.UNREGISTERED in codes(source)
    assert "two Flights of one name" in details(source, "apply")
    assert "two Flights of this source's command" in details(source, "apply")
    assert len([f for f in source.flights if not f.registered]) == 1


def test_two_sources_naming_one_flight_and_two_rows_of_one_command(world):
    world.deploy("shop")
    world.deploy("billing")
    shared = world.id("shop", "apply")
    world.con.execute(
        "UPDATE cdc_ops.main.flights SET flight_id = ? WHERE source_id = 'billing' AND "
        "command = 'apply'",
        [shared],
    )
    found, _ = world.inventory()
    assert "another source's row names the Flight" in details(found["shop"], "apply")
    assert "the Flight isn't this source's stub" in details(found["billing"], "apply")


def test_mixed_and_disagreeing_pins_conflict(world):
    world.deploy("shop")
    world.con.execute("UPDATE cdc_ops.main.flights SET package = '0.0.9' WHERE command = 'apply'")
    source = world.inventory()[0]["shop"]
    assert "the registry's rows have different packages" in details(source)
    assert "the saved file's pin differs from the registry" in details(source)
    assert "the live requirements pin differs from the registry" in details(source, "apply")


def test_a_revision_from_another_organization_is_not_rebuilt(world):
    world.deploy("shop")
    world.con.execute("UPDATE cdc_deploy.main.deploy_files SET org = 'other'")
    source = world.inventory()[0]["shop"]
    assert si.CONFLICTING in codes(source)


def test_a_first_apply_that_recorded_nothing_is_unregistered(world):
    world.deploy("shop")
    world.con.execute("DELETE FROM cdc_ops.main.flights")
    source = world.inventory()[0]["shop"]
    assert si.UNREGISTERED in codes(source) and source.state == inspection.PRESENT


# --- the file ----------------------------------------------------------------------------------


def test_a_commit_pin_is_reported(world):
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{t.SHA}"'})
    source = world.inventory()[0]["shop"]
    assert si.COMMIT_PIN in codes(source) and source.desired is None


def test_an_invalid_saved_file_leaks_nothing(world, caplog):
    world.deploy("shop")
    marker = "zz_private_marker"
    world.store.store("shop", ORG, f'source = "{marker}\n', {}, "d", PIN, PIN, "owner")
    with caplog.at_level(logging.DEBUG):
        found, whole = world.inventory()
    source = found["shop"]
    assert si.INVALID_FILE in codes(source)
    assert marker not in repr(whole) + repr(source) + caplog.text


def test_the_results_hold_nothing_from_the_deploy_file(world):
    world.deploy("shop")
    found, whole = world.inventory()
    text = repr(whole) + repr([dataclasses.astuple(s.flights[0]) for s in found.values()
                               if s.flights])  # fmt: skip
    assert "cdc_pg" not in text and "public.orders" not in text
    world.con.execute("UPDATE cdc_ops.main.flights SET written_by = 'someone@example.com'")
    found, whole = world.inventory()
    assert "someone@example.com" not in repr(whole)
    assert [r["written_by_you"] for r in found["shop"].registered][0] is False


def test_an_override_serves_only_a_source_with_no_saved_file(world):
    world.deploy("shop", save=False)
    world.deploy("billing")
    path = world.path("shop")
    found, _ = world.inventory(overrides={"shop": path, "billing": world.path("billing")})
    shop = found["shop"]
    assert shop.problems == () and shop.revision is None and shop.desired.package == TARGET
    assert "an override file, and a saved one" in details(found["billing"])


def test_an_override_for_another_source_is_refused(world):
    world.deploy("shop", save=False)
    found, _ = world.inventory(sources=["shop"], overrides={"shop": world.path("billing")})
    assert "the file names another source or organization" in details(found["shop"])
    assert found["shop"].desired is None


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_repin_changes_only_the_package_value(newline):
    text = newline.join(
        ['# package = "0.0.1" is the pin', 'org = "o"', 'package = "0.0.1"  # "0.0.1"', ""]
    )
    assert si.repin(text, "0.0.2") == text.replace('package = "0.0.1"  #', 'package = "0.0.2"  #')


def test_repin_leaves_another_sections_package_alone():
    text = 'package = "0.0.1"\nnote = """\npackage = "0.0.1"\n"""\n[secrets]\npackage = "p"\n'
    assert si.repin(text, "0.0.2") == text.replace('package = "0.0.1"', 'package = "0.0.2"', 1)


@pytest.mark.parametrize(
    "text",
    [
        'org = "o"\n',  # no package
        '"package" = "0.0.1"\n',  # a quoted key
        "package = '''0.0.1'''\n",
        "package = 1\n",
        "not toml [",
    ],
)
def test_repin_refuses_what_it_cannot_change_alone(text):
    assert si.repin(text, "0.0.2") is None


def test_the_release_defaults_drift_compares_are_stable():
    """Drift compares the rebuilt schedule, runtime and instance with the live ones, so these
    must not move between releases without the inventory knowing (docs/flights.md's table)."""
    assert {c: (d.schedule, d.max_runtime_sec, d.instance) for c, d in df.DEFAULTS.items()} == {
        "preflight": (None, 600, None),
        "ingest": (None, 900, "F16"),
        "apply": ("*/10 * * * *", 900, "F16"),
        "backfill": (None, 1800, None),
        "compact": ("0 3 * * *", 900, None),
        "table-action": (None, 300, None),
        "table-membership": (None, 300, None),
        "quarantine": (None, 300, None),
        "epoch": (None, 600, None),
        "delete-source": (None, 600, None),
    }


# --- report lines -------------------------------------------------------------------------


def test_every_code_has_report_wording():
    codes_defined = {
        v for k, v in vars(si).items()
        if k.isupper() and not k.startswith("_") and isinstance(v, str) and re.fullmatch(r"[a-z_]+", v)
        and k not in ("PRESENT", "ABSENT", "UNKNOWN", "PROBLEM", "UNCHECKED", "NOTE", "OK",
                      "RETRY", "APPROVAL", "VERIFICATION", "INCOMPATIBLE", "DECISION")
    }  # fmt: skip
    assert codes_defined == set(si.REPORTED)
    for code, (state, kind, next_step) in si.REPORTED.items():
        assert (kind is None) == (state == inspection.NOTE)
        assert (next_step is None) == (state == inspection.NOTE or code == si.DRIFT)


def test_a_clean_source_has_one_ok_line(world):
    world.deploy("shop")
    [line] = si.problems(world.inventory()[0]["shop"])
    assert (line.code, line.state, line.next_step, line.kind) == ("inventory:ok", "ok", None, None)


def test_report_lines_name_commands_and_settings_and_nothing_else(world):
    world.deploy("shop", **ENABLED)
    flight = world.fake.flights_[world.id("shop", "ingest")]
    flight["summary"]["schedule_status"] = "DISABLED"
    world.sync()
    lines = si.problems(world.inventory()[0]["shop"])
    assert [line.code for line in lines] == ["inventory:drift:ingest"]
    assert lines[0].summary.startswith("the ingest command's Flight: ")
    assert lines[0].summary.endswith("(schedule)") and lines[0].kind == inspection.DECISION
    text = repr(lines)
    for private in (world.id("shop", "ingest"), "cdc-shop-ingest", "cdc_pg", "public.orders"):
        assert private not in text


def test_a_failed_shared_read_is_reported_once_and_never_reads_as_ok(world, monkeypatch):
    world.deploy("shop")
    world.deploy("billing")
    monkeypatch.setattr(df.MD, "flight_registry", lambda self, database="cdc_ops": 1 / 0)
    found, whole = world.inventory()
    for source in found.values():
        assert "inventory:ok" not in {line.code for line in si.problems(source)}
    [line] = si.shared_problems(whole)
    assert (line.code, line.state, line.kind) == ("inventory:unknown", "unchecked", "verification")
    assert line.next_step == inspection.READ_AGAIN


def test_unselected_sources_are_a_note(world):
    world.deploy("shop")
    world.deploy("billing")
    _, whole = world.inventory(sources=["shop"])
    [line] = si.shared_problems(whole)
    assert (line.state, line.kind) == ("note", None) and line.summary.endswith(": billing")


def test_one_unreadable_flight_is_reported_once(world, monkeypatch):
    world.deploy("shop")
    world.deploy("billing")
    version = world.fake.flights_[world.id("shop", "apply")]["versions"][-1]
    world.fake.add("someone-elses", **version)
    world.sync()
    bad = world.id("shop", "apply")
    bad = next(f for f, v in world.fake.flights_.items()
               if v["summary"]["flight_name"] == "someone-elses")  # fmt: skip
    real = df.MD.state
    monkeypatch.setattr(df.MD, "state", lambda self, fid: 1 / 0 if fid == bad else real(self, fid))
    found, whole = world.inventory()
    for source in found.values():
        assert not [x for x in si.problems(source) if x.code == "inventory:unknown"]
        assert "inventory:ok" not in {x.code for x in si.problems(source)}
    assert [x.code for x in si.shared_problems(whole)] == ["inventory:unknown"]


def steps(source):
    return {line.code: line.next_step for line in si.problems(source)}


def test_a_registry_conflict_never_advises_removing_a_flight(world):
    world.deploy("shop")
    world.deploy("billing")
    world.con.execute(
        "UPDATE cdc_ops.main.flights SET flight_id = ? WHERE source_id = 'billing' AND "
        "command = 'apply'",
        [world.id("shop", "apply")],
    )
    step = steps(world.inventory()[0]["shop"])["inventory:duplicate:apply"]
    assert "remove" not in step and "registry rows" in step


def test_a_rename_or_grant_is_never_undone_by_an_apply(world):
    world.deploy("shop")
    backfill = world.id("shop", "backfill")
    world.fake.flights_[backfill]["summary"]["flight_name"] = "renamed"
    world.fake.grants[world.id("shop", "apply")] = 1
    world.sync()
    found = steps(world.inventory()[0]["shop"])
    assert found["inventory:drift:backfill"] == "rename the Flight back in MotherDuck"
    assert found["inventory:drift:apply"] == "remove the grant on the Flight in MotherDuck"


def test_an_override_beside_a_saved_file_advises_removing_the_entry(world):
    world.deploy("shop")
    source = world.inventory(overrides={"shop": world.path("shop")})[0]["shop"]
    assert "[source.<id>]" in steps(source)["inventory:conflicting"]


def test_a_source_nothing_records_is_one_line(world):
    world.deploy("shop")
    [line] = si.problems(world.inventory(sources=["nobody"])[0]["nobody"])
    assert (line.code, line.state, line.kind) == ("inventory:absent", "problem", "decision")


def test_an_unrecorded_version_advises_a_redeploy_not_a_retry(world):
    world.deploy("shop")
    world.con.execute("UPDATE cdc_ops.main.flights SET flight_version = NULL")
    for step in steps(world.inventory()[0]["shop"]).values():
        assert step == "plan and apply the source's deploy file, which records it"


# --- a recognised release --------------------------------------------------------------------

OLD = "0.5.3"  # RECOGNISED in support.TIERS


def test_a_recognised_releases_settings_are_not_compared_and_never_block(world):
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{OLD}"'})
    flight = world.fake.flights_[world.id("shop", "preflight")]
    flight["versions"][-1]["config"]["CDC_TABLES"] = '["public.other"]'  # edited by hand
    world.sync()
    source = world.inventory()[0]["shop"]
    assert not source.blocked and codes(source) == [si.NOT_COMPARED]
    [line] = si.problems(source)
    assert (line.state, line.kind) == ("unchecked", "verification")
    assert line.summary == "settings not compared: this tool can't render release 0.5.3"
    assert source.desired.package == TARGET


def test_a_recognised_release_still_compares_what_needs_no_render(world):
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{OLD}"', **ENABLED})
    flight = world.fake.flights_[world.id("shop", "ingest")]
    flight["summary"]["schedule_status"] = "DISABLED"
    flight["versions"][-1]["max_runtime_sec"] += 1
    world.sync()
    source = world.inventory()[0]["shop"]
    assert source.blocked
    assert set(fields(source, si.DRIFT)) == {"schedule", "max_runtime_sec"}
    flight["summary"]["current_version"] += 1
    world.sync()
    assert si.UNRECORDED in codes(world.inventory()[0]["shop"])


@pytest.mark.parametrize("ssh", [False, True])
def test_the_secrets_compared_without_a_render_are_the_renders(world, ssh):
    replace = {}
    if ssh:
        replace["[logs]"] = (
            '[ssh]\nhost = "bastion"\nuser = "u"\nsecret = "cdc_ssh"\n'
            f'host_key = "{HOST_KEY}"\n[logs]'
        )
    src = df.load_source(world.path("shop", **replace))
    for command in src.commands():
        assert si._saved_secrets(src, command) == df.desired(src, command, {}, PIN).secrets


@pytest.mark.parametrize("pin", ["0.9.0", "0.5.2"])
def test_a_release_this_tool_doesnt_know_blocks_and_has_no_desired_file(world, pin):
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{pin}"'})
    source = world.inventory()[0]["shop"]
    assert source.blocked and codes(source) == [si.UNKNOWN_RELEASE] and source.desired is None
    [line] = si.problems(source)
    assert (line.state, line.kind) == ("problem", "incompatible") and pin in line.summary


def test_an_unknown_live_release_blocks_too(world):
    world.deploy("shop")
    flight = world.fake.flights_[world.id("shop", "apply")]
    flight["versions"][-1]["requirements_txt"] = "motherduck-cdc-flight==0.9.0\n"
    flight["summary"]["current_version"] += 1
    world.sync()
    source = world.inventory()[0]["shop"]
    assert si.UNKNOWN_RELEASE in codes(source) and source.desired is None
    assert "inventory:ok" not in {line.code for line in si.problems(source)}


def test_an_opted_out_flight_is_a_note_beside_ok(world):
    world.deploy("shop")
    world.con.execute("DELETE FROM cdc_ops.main.flights")
    world.con.execute("DELETE FROM cdc_deploy.main.deploy_files")
    world.deploy("shop", **{"[destructive]\nenabled = true": "[destructive]\nenabled = false"})
    lines = si.problems(world.inventory()[0]["shop"])
    assert sorted(line.state for line in lines) == ["note", "note", "ok"]


# --- the planned step -------------------------------------------------------------------------


def step_of(world, source="shop"):
    found = world.inventory()[0][source]
    return si.planned(df.MD(Guard(world.con)), found, TARGET)


def releases_table(world, **levels):
    world.con.execute("CREATE SCHEMA IF NOT EXISTS cdc_internal.shop")
    world.con.execute(
        "CREATE OR REPLACE TABLE cdc_internal.shop.releases "
        "(command VARCHAR, keyless_guard INT, not_deployed_by VARCHAR)"
    )
    for command, level in levels.items():
        world.con.execute(
            "INSERT INTO cdc_internal.shop.releases VALUES (?, ?, NULL)",
            [command.replace("_", "-"), level],
        )


def test_an_upgrade_step_lists_what_it_changes_and_what_it_was_planned_on(world):
    world.deploy("shop")
    step = step_of(world)
    assert (step.action, step.reason, step.id, step.dependents) == ("update", None, None, None)
    assert "apply: update source_code, requirements_txt" in step.changes
    assert "apply: setting EXPECTED_VERSION changed" in step.changes
    assert step.before["apply:version"] == "1" and len(step.before["apply:live"]) == 64
    assert len(step.content) == 64 and step.content == step_of(world).content


def test_the_step_digest_is_the_deploys_own(world):
    world.deploy("shop")
    found = world.inventory()[0]["shop"]
    ours = df.plan_source(df.MD(Guard(world.con)), found.desired, TARGET)
    theirs = df.run(world.fake, found.desired, TARGET)
    assert ours.digest == theirs.summary["digest"]


def test_a_hand_edited_setting_of_a_recognised_release_shows_as_overwritten(world):
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{OLD}"'})
    flight = world.fake.flights_[world.id("shop", "preflight")]
    version = flight["versions"][-1]
    version["config"] = version["config"] | {"CDC_TABLES": '["public.other"]', "BY_HAND": "s3cr3t"}
    world.sync()
    step = step_of(world)
    assert step.action == "update" and step.reason is None
    assert step.changes[0] == "settings not compared: this tool can't render release 0.5.3"
    assert "preflight: config CDC_TABLES changed" in step.changes
    assert "preflight: config BY_HAND removed" in step.changes
    assert "s3cr3t" not in str(step) and "public.other" not in str(step)


def test_a_change_inside_a_differing_field_moves_the_fingerprint(world):
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{OLD}"'})
    version = world.fake.flights_[world.id("shop", "preflight")]["versions"][-1]
    seen = []
    for value in ('["public.one"]', '["public.two"]'):
        version["config"] = version["config"] | {"CDC_TABLES": value}
        world.sync()
        seen.append(step_of(world))
    assert seen[0].changes == seen[1].changes
    assert seen[0].before["preflight:live"] != seen[1].before["preflight:live"]


def current_source(world, **replace):
    """A source whose Flights are already the target's, so a release record is all that can
    change."""
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{TARGET}"'}, **replace)
    found = world.inventory()[0]["shop"]
    plan = df.run(world.fake, found.desired, TARGET)
    df.run(world.fake, found.desired, TARGET, apply=True, expect=plan.summary["digest"])
    world.sync()
    return dataclasses.replace(found, problems=())


# The level this code records, so what record() stores and a plan of TARGET would write.
HERE = releases.STAMP["apply"]


def record(world, found, **levels):
    stamped = {c.replace("-", "_"): HERE for c in releases.STAMP}
    releases_table(world, **{**stamped, **levels})
    return si.planned(df.MD(Guard(world.con)), found, TARGET)


def test_a_release_record_write_is_a_change_even_when_the_flights_are_current(world):
    found = current_source(world)
    assert record(world, found).action == "unchanged"
    step = record(world, found, apply=HERE - 1, compact=HERE + 1)
    assert step.action == "update"
    assert set(step.changes) == {
        f"apply: release level {HERE - 1} -> {HERE}",
        f"compact: release level {HERE + 1} -> {HERE}",
    }
    assert step.before["ingest:level"] == str(HERE)
    assert step.before["revision"] == "1"
    world.con.execute("DELETE FROM cdc_internal.shop.releases WHERE command = 'compact'")
    step = si.planned(df.MD(Guard(world.con)), found, TARGET)
    assert f"compact: release level none -> {HERE}" in step.changes


def test_the_planned_level_is_the_target_releases_not_this_tools(world, monkeypatch):
    found = current_source(world)
    target = copy.deepcopy(manifest.facts(TARGET))
    target["levels"] = {c: level - 1 for c, level in target["levels"].items()}
    monkeypatch.setattr(manifest, "facts", lambda package: target)
    step = record(world, found)  # the store records this code's levels
    assert step.action == "update"
    assert f"apply: release level {HERE} -> {HERE - 1}" in step.changes
    stamped = {c.replace("-", "_"): HERE - 1 for c in releases.STAMP}
    assert record(world, found, **stamped).action == "unchanged"


def test_declaring_an_opted_out_reader_is_a_change(world):
    off = {"[destructive]\nenabled = true": "[destructive]\nenabled = false"}
    found = current_source(world, **off)
    reader = releases.DESTRUCTIVE_READERS[0]
    assert record(world, found).action == "unchanged"  # a level recorded: left alone
    world.con.execute("DELETE FROM cdc_internal.shop.releases WHERE command = ?", [reader])
    step = si.planned(df.MD(Guard(world.con)), found, TARGET)
    assert step.action == "update" and step.before[f"{reader}:level"] == "none"
    assert step.changes == (f"{reader}: release record none -> not deployed",)
    world.con.execute("INSERT INTO cdc_internal.shop.releases VALUES (?, NULL, 'owner')", [reader])
    step = si.planned(df.MD(Guard(world.con)), found, TARGET)
    assert step.action == "unchanged" and step.before[f"{reader}:level"] == "not deployed"


def test_a_blocking_finding_blocks_the_step_and_a_failed_read_makes_it_unknown(world, monkeypatch):
    world.deploy("shop")
    found = world.inventory()[0]["shop"]
    drifted = si.Problem(si.DRIFT, "differs from the saved file", "apply", ("schedule",))
    step = si.planned(None, dataclasses.replace(found, problems=(drifted,)), TARGET)
    assert step.action == "blocked" and "(schedule)" in step.reason and step.content is None
    unread = si.Problem(si.UNREADABLE, "can't read the registry (OSError)", shared=True)
    step = si.planned(None, dataclasses.replace(found, problems=(unread,)), TARGET)
    assert step.action == "unknown"
    monkeypatch.setattr(df.MD, "release_levels", lambda self, source: 1 / 0)
    step = step_of(world)
    assert (step.action, step.reason) == ("unknown", "couldn't plan the source (ZeroDivisionError)")


@pytest.mark.parametrize(
    "message, action",
    [
        ("refused: missing Flights secret(s) ['cdc_pg']", "blocked"),
        ("refused: couldn't read the source's store (OSError); retry", "unknown"),
        ("refused: can't list every Flight in one page of 1000", "unknown"),
    ],
)
def test_the_deploys_refusals_keep_their_text_to_themselves(world, monkeypatch, message, action):
    world.deploy("shop")

    def refuse(*a, **k):
        raise SystemExit(message)

    monkeypatch.setattr(df, "plan_source", refuse)
    step = step_of(world)
    assert step.action == action and "cdc_pg" not in step.reason


def test_a_refused_flight_blocks_the_step(world):
    world.deploy("shop")
    found = world.inventory()[0]["shop"]
    world.fake.grants[world.id("shop", "apply")] = 1
    world.sync()
    step = si.planned(df.MD(Guard(world.con)), found, TARGET)
    assert step.action == "blocked" and "apply" in step.reason
