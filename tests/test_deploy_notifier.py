"""scripts/deploy_notifier.py against the in-memory MotherDuck of test_deploy_flights."""

import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))
from test_deploy_flights import FakeMD  # noqa: E402

from cdc_flight.deploy import build_notifier  # noqa: E402
from cdc_flight.deploy import deploy_notifier as dn  # noqa: E402

FILE = """
org = "my-org"

[notifier]
routes = "slack:page,notify,digest;pagerduty:page"
dive_url = "https://app.motherduck.com/dives/x"
digest_hour_utc = 7

[alerts]
[alerts.mirror_behind]
threshold = 30
"""


def write(tmp_path, text=FILE):
    path = tmp_path / "notifier.toml"
    path.write_text(text)
    return path


def md():
    m = FakeMD(secrets=("cdc_alerts",))
    m.register_calls = []

    def register(source, rows, package, version, user, alerts=(), database="cdc_ops"):
        m.register_calls.append(
            dict(source=source, rows=rows, package=package, alerts=alerts, database=database)
        )
        return "written"

    def install_alerts_view(database="cdc_ops"):
        m.calls.append(("install_alerts_view", database))
        return "created"

    m.register, m.install_alerts_view = register, install_alerts_view
    return m


def run(m, path, *args, capsys):
    if "--apply" in args and "--expect" not in args:
        dn.main([str(path)], md=m)
        found = re.search(r"^plan digest: (\w+)$", capsys.readouterr().out, re.M)
        args = (*args, "--expect", found.group(1))
    code = dn.main([str(path), *args], md=m)
    out = capsys.readouterr().out
    return code, out, json.loads(out.splitlines()[-1])


def test_load_builds_the_config(tmp_path):
    nf = dn.load(write(tmp_path))
    assert nf.config["CDC_ALERT_ROUTES"] == "slack:page,notify,digest;pagerduty:page"
    assert (
        nf.config["CDC_ALERT_DIGEST_HOUR_UTC"] == "7"
        and nf.config["CDC_ALERT_SECRET"] == "cdc_alerts"
    )
    assert nf.schedule == "*/5 * * * *" and nf.alerts == (("mirror_behind", 30.0, True, None),)


@pytest.mark.parametrize(
    "edit, message",
    [
        (('routes = "slack:page,notify,digest;pagerduty:page"', ""), "routes is required"),
        (('routes = "slack:page,notify,digest;pagerduty:page"', 'routes = "  "'), 'or "none"'),
        (
            ('routes = "slack:page,notify,digest;pagerduty:page"', 'routes = "none;slack"'),
            "unknown channel",
        ),
        (
            ('routes = "slack:page,notify,digest;pagerduty:page"', 'routes = "sms:page"'),
            "unknown channel",
        ),
        (("digest_hour_utc = 7", "digest_hour_utc = 25"), "0..23"),
        (("digest_hour_utc = 7", 'schedule = "often"'), "5-field cron"),
        (("digest_hour_utc = 7", "color = 1"), "unknown key"),
        (
            ('dive_url = "https://app.motherduck.com/dives/x"', 'dive_url = "postgres://u:p@h/db"'),
            "credential",
        ),
        (
            ('routes = "slack:page,notify,digest;pagerduty:page"', 'routes = "email:page"'),
            "email needs",
        ),
        (("threshold = 30", "threshold = -1"), "finite number"),
        (
            (
                "digest_hour_utc = 7",
                'digest_hour_utc = 7\n[notifier.email]\nto = ["password=hunter2"]',
            ),
            "credential",
        ),
    ],
)
def test_a_bad_file_is_refused_before_any_call(tmp_path, edit, message):
    m = md()
    with pytest.raises(SystemExit, match=message):
        dn.main([str(write(tmp_path, FILE.replace(*edit)))], md=m)
    assert m.calls == []


def test_plan_then_apply_creates_registers_and_installs(tmp_path, capsys):
    m = md()
    path = write(tmp_path)
    code, out, summary = run(m, path, capsys=capsys)
    assert code == 0 and summary["result"] == "plan" and "create" in out
    assert "alerts (every source's defaults): mirror_behind threshold=30" in out
    code, out, summary = run(m, path, "--apply", capsys=capsys)
    assert code == 0 and summary["applied"] == "create" and summary["result"] == "ok", summary
    [flight] = [f for f in m.flights_.values() if f["summary"]["flight_name"] == "cdc-notifier"]
    version = flight["versions"][-1]
    assert version["source_code"] == build_notifier.source()
    assert version["requirements_txt"] == build_notifier.requirements()
    assert (
        version["flight_secret_names"] == ["cdc_alerts"]
        and version["max_runtime_sec"] == dn.MAX_RUNTIME_S
    )
    assert flight["summary"]["schedule_cron"] == "*/5 * * * *"
    [reg] = m.register_calls
    assert reg["source"] == "*" and reg["database"] == "cdc_ops"
    assert reg["rows"][0]["command"] == "notify" and reg["rows"][0]["interval_s"] == 300
    assert reg["alerts"] == (("mirror_behind", 30.0, True, None),)
    assert summary["registry"] == "written" and summary["alerts_view"] == "created"
    # Unchanged: nothing updated, still registered.
    code, out, summary = run(m, path, "--apply", capsys=capsys)
    assert code == 0 and summary["applied"] == "unchanged" and len(m.register_calls) == 2


def test_a_changed_file_after_approval_is_refused(tmp_path, capsys):
    m = md()
    path = write(tmp_path)
    dn.main([str(path)], md=m)
    approved = re.search(r"^plan digest: (\w+)$", capsys.readouterr().out, re.M).group(1)
    path.write_text(FILE + "\n[alerts.slot_lost]\nenabled = false\n")
    with pytest.raises(SystemExit, match="differs from the approved"):
        dn.main([str(path), "--apply", "--expect", approved], md=m)
    assert not any(isinstance(c, tuple) and c[0] == "create" for c in m.calls)


def test_refusals(tmp_path, capsys):
    path = write(tmp_path)
    m = md()
    m.add("cdc-notifier", owner="someone-else")
    code, out, summary = run(m, path, capsys=capsys)
    assert code == 1 and "someone else's" in out
    m = md()
    fid = m.add("cdc-notifier", source_code="print('hello')")
    code, out, _ = run(m, path, capsys=capsys)
    assert code == 1 and "not the notifier build" in out
    code, out, _ = run(m, path, "--adopt", capsys=capsys)
    assert code == 0 and "update" in out
    m.grants[fid] = 1
    code, out, _ = run(m, path, capsys=capsys)
    assert code == 1 and "grantees" in out


def test_a_missing_secret_or_org_is_refused(tmp_path):
    m = md()
    m.secrets = set()
    with pytest.raises(SystemExit, match="missing Flights secret 'cdc_alerts'"):
        dn.main([str(write(tmp_path))], md=m)
    m = md()
    m.org = "other"
    with pytest.raises(SystemExit, match="organization"):
        dn.main([str(write(tmp_path))], md=m)


def test_the_chart_and_the_progress_lines_agree():
    """Every chart node is a step the notifier reports, and every step is in the chart."""
    chart = (ROOT / "src/cdc_flight/deploy/charts/notify.mmd").read_text()
    nodes = set(re.findall(r"\b([a-z_]+)[\[{]", chart))
    source = (ROOT / "src/cdc_flight/notifier.py").read_text()
    steps = set(re.findall(r'step\("([a-z_]+)"', source))
    assert nodes == steps, nodes ^ steps


NO_CHANNELS = FILE.replace('routes = "slack:page,notify,digest;pagerduty:page"', 'routes = "none"')


def test_no_channels_deploys_without_a_secret(tmp_path, capsys):
    m = md()
    m.secrets = set()  # no cdc_alerts secret in the org: not needed
    path = write(tmp_path, NO_CHANNELS)
    nf = dn.load(path)
    assert nf.secret is None and nf.config["CDC_ALERT_ROUTES"] == "none"
    code, out, summary = run(m, path, capsys=capsys)
    assert code == 0 and "  channels: none (alerts recorded only)\n" in out
    code, out, summary = run(m, path, "--apply", capsys=capsys)
    assert summary["result"] == "ok" and summary["registry"] == "written", summary
    [flight] = [f for f in m.flights_.values() if f["summary"]["flight_name"] == "cdc-notifier"]
    version = flight["versions"][-1]
    assert version["flight_secret_names"] == [] and version["config"]["CDC_ALERT_ROUTES"] == "none"


def test_no_channels_attaches_a_named_secret(tmp_path):
    nf = dn.load(
        write(
            tmp_path,
            NO_CHANNELS.replace(
                "digest_hour_utc = 7", 'digest_hour_utc = 7\nsecret = "cdc_alerts"'
            ),
        )
    )
    assert nf.secret == "cdc_alerts" and dn.desired(nf).secrets == ("cdc_alerts",)


def test_routed_channels_print_no_none_line(tmp_path, capsys):
    code, out, _ = run(md(), write(tmp_path), capsys=capsys)
    assert code == 0 and "channels: none" not in out
