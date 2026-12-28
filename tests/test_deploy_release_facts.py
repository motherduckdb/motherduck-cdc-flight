"""A deploy of an older release by a newer tool: everything the Flights and the change log get
comes from that release's facts, never from this code (dev-docs/releases.md)."""

import copy

import pytest
from test_deploy_flights import SHA, VERSION, FakeMD, run, source_file

from cdc_flight.core.ops import releases
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import manifest, origin

HERE = manifest.facts(SHA)


def older(monkeypatch, **change):
    """Make SHA's release an older one: this code's facts, changed by `change` (a callable per
    key), with every level one below this code's."""
    release = copy.deepcopy(HERE)
    release["levels"] = {c: level - 1 for c, level in release["levels"].items()}
    for edit in change.values():
        edit(release)
    monkeypatch.setattr(manifest, "facts", lambda package: release)
    return release


def defaults(setting, value):
    def edit(release):
        for command in release["commands"].values():
            if setting in command["bake"]:
                command["bake"][setting]["default"] = value

    return edit


def without_setting(setting):
    def edit(release):
        for command in release["commands"].values():
            command["bake"].pop(setting, None)

    return edit


def without_command(name):
    def edit(release):
        release["order"].remove(name)
        del release["commands"][name]
        release["levels"].pop(name, None)
        release["log_readers"] = [c for c in release["log_readers"] if c != name]
        for command in release["commands"].values():
            command["depends"] = [d for d in command["depends"] if d != name]

    return edit


def applied(tmp_path, capsys, md=None, **replace):
    md = md or FakeMD()
    path = source_file(tmp_path, **replace)
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0, out
    return md, path


def stubs(md):
    return {f["summary"]["flight_name"]: f["versions"][-1] for f in md.flights_.values()}


def test_the_recorded_levels_are_the_releases(tmp_path, capsys, monkeypatch):
    release = older(monkeypatch)
    md, _ = applied(tmp_path, capsys)
    assert md.levels == release["levels"]
    assert all(md.levels[c] == releases.STAMP[c] - 1 for c in releases.LOG_READERS)


@pytest.mark.parametrize(
    "setting, own, theirs, line",
    [
        ("deletes", "hard", "soft", "DELETES = "),
        ("dropped_columns", "retire", "remove", "DROPPED_COLUMNS = "),
        ("type_widening", "in_place", "hold", "TYPE_WIDENING = "),
        ("table_renames", "follow", "hold", "TABLE_RENAMES = "),
    ],
)
def test_a_stated_value_is_baked_when_it_differs_from_the_releases_default(
    tmp_path, capsys, monkeypatch, setting, own, theirs, line
):
    older(monkeypatch, d=defaults(setting, theirs))
    stated = f'[apply]\n{setting} = "{own}"'
    md, _ = applied(tmp_path, capsys, **{'#__[apply]\n#__dropped_columns__=__"retire"': stated})
    # This code's default, stated: that release would apply its own, so it gets a line.
    assert f"{line}{own!r}\n" in stubs(md)["cdc-shop-apply"]["source_code"]


def test_an_omitted_setting_gets_no_line_and_the_releases_logs_days(tmp_path, capsys, monkeypatch):
    older(monkeypatch, d=defaults("deletes", "soft"), days=defaults("logs_days", 3))
    md, _ = applied(tmp_path, capsys, **{"days__=__7__": ""})
    source = stubs(md)["cdc-shop-apply"]["source_code"]
    assert "DELETES" not in source and "LOGS_DAYS = 3\n" in source
    assert {row["logs_days"] for row in md.registered[-1][1]} == {3}


def test_flight_settings_default_to_the_releases(tmp_path, monkeypatch):
    def slower(release):
        release["commands"]["apply"]["defaults"].update(schedule="*/30 * * * *", instance="F4")

    older(monkeypatch, d=slower)
    apply = df.load_source(source_file(tmp_path)).flights["apply"]
    assert (apply.schedule, apply.instance) == ("*/30 * * * *", "F4")


@pytest.mark.parametrize(
    "setting, stated, key",
    [
        ("concurrency", "[backfill]\nconcurrency = 2", "backfill.concurrency"),
        ("type_widening", '[apply]\ntype_widening = "hold"', "apply.type_widening"),
    ],
)
def test_a_stated_setting_the_release_lacks_is_refused(
    tmp_path, capsys, monkeypatch, setting, stated, key
):
    older(monkeypatch, d=without_setting(setting))
    path = source_file(tmp_path, text=source_file(tmp_path).read_text() + f"\n{stated}\n")
    with pytest.raises(SystemExit, match=f"has no {key} setting"):
        run(FakeMD(), path, capsys=capsys)


def test_a_value_the_release_doesnt_accept_is_refused(tmp_path, capsys, monkeypatch):
    def fewer(release):
        for command in release["commands"].values():
            if "pg_ca" in command["bake"]:
                command["bake"]["pg_ca"]["values"] = ["rds-us-east-1"]

    older(monkeypatch, d=fewer)
    with pytest.raises(SystemExit, match="doesn't accept this value of pg_ca"):
        run(FakeMD(), source_file(tmp_path), capsys=capsys)


def test_a_command_and_an_owner_field_only_this_code_has_never_reach_the_release(
    tmp_path, capsys, monkeypatch
):
    def fewer_fields(release):
        release["commands"]["epoch"]["owner_fields"].remove("notify_flight")

    def no_membership_key(release):
        release["commands"]["apply"]["config_keys"].remove("CDC_MEMBERSHIP_FLIGHT_ID")

    release = older(
        monkeypatch,
        c=without_command("table-membership"),
        f=fewer_fields,
        k=no_membership_key,
    )
    md = FakeMD()
    md.notify_id = "00000000-0000-0000-0000-000000000009"
    applied(tmp_path, capsys, md=md)
    assert sorted(stubs(md)) == sorted(f"cdc-shop-{c}" for c in release["order"])
    assert "notify_flight" not in stubs(md)["cdc-shop-epoch"]["source_code"]
    assert "CDC_MEMBERSHIP_FLIGHT_ID" not in stubs(md)["cdc-shop-apply"]["config"]


def test_an_older_release_replans_as_unchanged(tmp_path, capsys, monkeypatch):
    older(monkeypatch)
    md, path = applied(tmp_path, capsys)
    steps = df.plan(md, df.load_source(path), VERSION)
    assert {s.action for s in steps} == {"unchanged"}


def test_an_installed_tool_reads_the_committed_manifest_and_never_guesses(monkeypatch):
    monkeypatch.setattr(origin, "checkout_root", lambda: None)
    facts = manifest.facts("0.6.0")
    assert facts == manifest.load("0.6.0") and "running" not in facts
    assert df.manifest.flight_chart(facts, "apply") == manifest.chart("0.6.0", "apply")
    for unknown in ("9.9.9", "0.5.3"):  # no manifest, and a recognition record only
        with pytest.raises(manifest.UnknownRelease, match=f"no manifest for release {unknown}"):
            manifest.facts(unknown)


def test_deploying_0_7_0_from_this_tool_records_0_7_0s_levels(tmp_path, capsys, monkeypatch):
    """This code is at a higher level: what's recorded for a source that stays on 0.7.0 is
    that release's."""
    monkeypatch.setattr(origin, "checkout_root", lambda: None)
    md, _ = applied(tmp_path, capsys, **{f'package = "{SHA}"': 'package = "0.7.0"'})
    assert md.levels == manifest.load("0.7.0")["levels"]
    assert set(md.levels.values()) == {releases.STAMP["apply"] - 1}
