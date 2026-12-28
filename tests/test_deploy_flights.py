"""scripts/deploy_flights.py against an in-memory MotherDuck (the MD_* functions' semantics)."""

import copy
import json
import re
import sys
import uuid
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from cdc_flight.deploy import build_flight  # noqa: E402
from cdc_flight.deploy import deploy_flights as df  # noqa: E402

EXAMPLE = ROOT / "docs/deploy_flights.example.toml"
VERSION = "0.0.1"
SHA = "0123456789abcdef0123456789abcdef01234567"
OTHER_SHA = "89abcdef0123456789abcdef0123456789abcdef"
ALL = list(df.ORDER)
# The example names rds-global.
from cdc_flight.sources.postgres import ca as _cas  # noqa: E402

CA = "rds-global" if "rds-global" in _cas.CAS else "rds-us-east-1"
CORE_AND_ACTIONS = [c for c in df.ORDER if c not in df.DESTRUCTIVE]


class FakeMD:
    """MD's interface over a dict: create/update with MD_CREATE/UPDATE_FLIGHT semantics
    (PATCH; config and secrets replaced whole), one version per change."""

    def __init__(self, org="my-org", user="owner", secrets=("cdc_pg", "cdc_flight_pkg")):
        self.org, self.user, self.secrets = org, user, set(secrets)
        self.flights_ = {}  # id -> dict(summary, versions)
        self.calls = []
        self.grants = {}
        self.registered = []  # register() calls: (source, rows, package, version)
        self.registry = "written"  # what register() returns, or an exception it raises
        self.view = "created"  # what install_alerts_view() returns, or an exception
        self.notify_id = ""  # the deployed notifier's Flight id (cdc_ops.flights '*')
        self.recorded = []  # record_releases() calls: (source, [commands])
        self.releases = "written"  # what record_releases() returns, or an exception
        self.deleted = False  # deleted_source(): in delete-source's tombstone, or an exception
        self.lifecycle = "absent"  # store_lifecycle(), or an exception
        self.stored_kind = (
            "absent"  # store_kind(): no store, a kind (None = postgres), or an exception
        )
        self.reused = []  # register()'s reuse flags
        # cdc_deploy.deploy_files: {source: [Revision, ...]}, or None (no database); `files`
        # an exception: reads and stores raise it. store_deploy_file() calls are logged in
        # `order` with register()'s, to check the file is written first.
        self.files = {}
        self.order = []

    def user_info(self):
        self.calls.append("user_info")
        return self.org, self.user

    def flights(self, owner_only):
        self.calls.append("flights")
        return [
            dict(
                flight_id=fid,
                flight_name=f["summary"]["flight_name"],
                owner_name=f["summary"]["owner_name"],
            )
            for fid, f in self.flights_.items()
            if not owner_only or f["summary"]["owner_name"] == self.user
        ]

    def state(self, fid):
        f = self.flights_[fid]
        return dict(f["summary"]), dict(f["versions"][-1])

    def grantees(self, fid):
        return self.grants.get(fid, 0)

    def secret_names(self):
        return set(self.secrets)

    def add(self, name, owner=None, **version):
        fid = str(uuid.uuid4())
        base = dict(source_code="", requirements_txt="", config={}, flight_secret_names=[],
                    instance_type="F4", max_runtime_sec=300, metadata={})  # fmt: skip
        base.update(version)
        self.flights_[fid] = dict(
            summary=dict(
                flight_name=name,
                owner_name=owner or self.user,
                current_version=1,
                schedule_cron=None,
                status="ACTIVE",
            ),  # fmt: skip
            versions=[base],
        )
        return fid

    def create(self, d):
        self.calls.append(("create", d.command))
        fid = self.add(
            d.name,
            source_code=d.source_code,
            requirements_txt=d.requirements_txt,
            config=dict(d.config),
            flight_secret_names=list(d.secrets),
            instance_type=d.instance or "F4",
            max_runtime_sec=d.max_runtime_sec,
            metadata={"chart": d.chart},
        )
        self.flights_[fid]["summary"]["schedule_cron"] = d.schedule
        self.flights_[fid]["summary"]["schedule_status"] = "ACTIVE" if d.schedule else None

    def update(self, fid, d, fields):
        self.calls.append(("update", d.command, tuple(fields)))
        f = self.flights_[fid]
        v = copy.deepcopy(f["versions"][-1])
        mapping = dict(source_code=("source_code", d.source_code),
                       requirements_txt=("requirements_txt", d.requirements_txt),
                       config=("config", dict(d.config)), secrets=("flight_secret_names", list(d.secrets)),
                       instance=("instance_type", d.instance), max_runtime_sec=("max_runtime_sec", d.max_runtime_sec),
                       chart=("metadata", {"chart": d.chart}))  # fmt: skip
        for field in fields:
            if field == "schedule" and not d.schedule:
                # As MotherDuck does (live test): '' disables, the cron stays.
                f["summary"]["schedule_status"] = "DISABLED"
            elif field == "schedule":
                f["summary"]["schedule_cron"] = d.schedule
                f["summary"]["schedule_status"] = "ACTIVE"
            else:
                key, value = mapping[field]
                v[key] = value
        if "source_code" in fields:
            v["metadata"] = {"chart": d.chart}
        f["versions"].append(v)
        f["summary"]["current_version"] += 1

    def record_releases(self, source, rows, release, absent=()):
        self.recorded.append((source, [r["command"] for r in rows]))
        self.levels = release["levels"]
        self.absent = tuple(absent)
        if isinstance(self.releases, Exception):
            raise self.releases
        return self.releases

    def notify_flight_id(self):
        return self.notify_id

    def install_alerts_view(self):
        self.calls.append("install_alerts_view")
        if isinstance(self.view, Exception):
            raise self.view
        return self.view

    def deleted_source(self, source):
        if isinstance(self.deleted, Exception):
            raise self.deleted
        return self.deleted

    def store_lifecycle(self, source):
        if isinstance(self.lifecycle, Exception):
            raise self.lifecycle
        return self.lifecycle

    def store_kind(self, source):
        if isinstance(self.stored_kind, Exception):
            raise self.stored_kind
        return self.stored_kind

    def deploy_file(self, source):
        if isinstance(self.files, Exception):
            raise self.files
        if self.files is None:
            return "no_database", None
        revisions = self.files.get(source, [])
        return "ok", revisions[-1] if revisions else None

    def store_deploy_file(self, src, plan_digest, version, user):
        from cdc_flight.deploy import deploy_store

        self.order.append("deploy_file")
        if isinstance(self.files, Exception):
            raise self.files
        if self.files is None:
            return "skipped:no_database"
        revisions = self.files.setdefault(src.source, [])
        sha = deploy_store.sha256(src.text)
        if revisions and (revisions[-1].toml_sha256, revisions[-1].ca_files) == (sha, src.ca_files):
            return f"unchanged:revision {revisions[-1].revision}"
        revisions.append(
            deploy_store.Revision(src.source, len(revisions) + 1, src.org, src.text, sha,
                                  dict(src.ca_files), plan_digest, src.package, version,
                                  "2026-12-10 12:00:00+00", user)
        )  # fmt: skip
        return f"written:revision {len(revisions)}"

    def register(self, source, rows, package, version, user, alerts=(), reuse=False):
        self.order.append("register")
        self.registered.append((source, rows, package, version))
        self.reused.append(reuse)
        self.alerts = alerts
        assert user == self.user  # md_user_info()'s username, as the audit records it
        if isinstance(self.registry, Exception):
            raise self.registry
        return self.registry

    def by_name(self, name):
        return next(fid for fid, f in self.flights_.items() if f["summary"]["flight_name"] == name)

    def current(self, name):
        return self.flights_[self.by_name(name)]["versions"][-1]


def source_file(tmp_path, text=None, name="shop.toml", **replace):
    body = text if text is not None else EXAMPLE.read_text()
    body = body.replace("0123456789abcdef0123456789abcdef01234567", SHA)
    body = body.replace('pg_ca = "rds-global"', f'pg_ca = "{CA}"')
    for old, new in replace.items():
        body = body.replace(old.replace("__", " "), new)
    path = tmp_path / name
    path.write_text(body)
    return path


# The example's [secrets] uncommented: a token install (a private copy of the repository).
WITH_TOKEN = {'# [secrets]\n# package = "cdc_flight_pkg"': '[secrets]\npackage = "cdc_flight_pkg"'}


def run(md, path, *args, capsys=None):
    """main(); an --apply without --expect first plans with the same flags and approves
    that plan's digest, as a human would."""
    args = list(args)
    if "--apply" in args and "--expect" not in args:
        planned = [a for a in args if a != "--apply"]
        try:
            df.main([str(path), *planned], md=md, version=VERSION)
        except SystemExit:
            pass
        text = capsys.readouterr().out if capsys else ""
        found = re.search(r"^plan digest: (\w+)$", text, re.M)
        args += ["--expect", found.group(1) if found else "none"]
    code = df.main([str(path), *args], md=md, version=VERSION)
    out = capsys.readouterr().out if capsys else ""
    return code, out


# --- the file -------------------------------------------------------------------------------


def test_the_example_loads_with_the_documented_defaults(tmp_path):
    src = df.load_source(source_file(tmp_path))
    assert (src.org, src.source, src.pg_ca, src.dsn_env) == ("my-org", "shop", CA, "cdc_pg_DSN")
    assert src.commands() == ALL and src.destructive and not src.ingest_enabled
    assert src.flights["apply"] == df.FlightSettings("cdc-shop-apply", "*/10 * * * *", 900, "F16")
    assert src.flights["epoch"].max_runtime_sec == 600


def test_the_defaults_table_is_the_documented_one():
    """docs/flights.md's table and DEFAULTS are the same, row for row."""
    text = (ROOT / "docs/flights.md").read_text()
    section = text.split("## Deploy a source's Flights", 1)[1].split("\n## ", 1)[0]
    rows = re.findall(r"^\| `([a-z-]+)` \| (.+?) \| (\d+) \| (\S+) \|", section, re.M)
    documented = {}
    for command, schedule, runtime, size in rows:
        cron = re.fullmatch(r"`((?:\S+ ){4}\S+)`", schedule)  # a cron; `[ingest] enabled` isn't
        documented[command] = (
            cron.group(1) if cron else None,
            int(runtime),
            None if size == "default" else size,
        )
    expected = {c: (d.schedule, d.max_runtime_sec, d.instance) for c, d in df.DEFAULTS.items()}
    assert documented == expected


@pytest.mark.parametrize(
    "edit, message",
    [
        ({'source = "shop"': 'source = "Shop"'}, "identifiers"),
        ({'org = "my-org"': 'org = ""'}, "org is required"),
        ({SHA: "main"}, "40-hex"),
        ({'key = "DSN"': 'key = "URL"'}, "end in DSN"),
        ({"[ingest]": '[flights.ingest]\nschedule = "* * * * *"\n[ingest]'}, "ingest schedule"),
        ({"[ingest]": '[flights.apply]\nschedule = "every minute"\n[ingest]'}, "5-field cron"),
        ({"[ingest]": '[flights.apply]\ninstance = "F64"\n[ingest]'}, "instance"),
        ({"[ingest]": '[flights.apply]\nname = "cdc-shop-ingest"\n[ingest]'}, "share a name"),
        ({"[ingest]": "[flights.nope]\n[ingest]"}, "unknown key"),
        ({"enabled = false": "enabled = false\nextra = 1"}, "unknown key"),
        (
            {'secret = "cdc_pg"': 'secret = "cdc_pg"\npublication = "postgres://u:p@h/db"'},
            "credential",
        ),
        ({"tables = [": 'tables = ["password=hunter2", '}, "credential"),
        ({'pg_ca = "rds-global"': 'pg_ca = "rds-mars-1"'}, "unknown CA"),
        ({'tables = ["public.orders", "public.customers"]': "tables = []"}, "non-empty"),
    ],
)
def test_a_bad_file_is_refused_before_any_network_call(tmp_path, edit, message):
    body = EXAMPLE.read_text().replace("0123456789abcdef0123456789abcdef01234567", SHA)
    body = body.replace('pg_ca = "rds-global"', f'pg_ca = "{CA}"')
    edit = {k.replace("rds-global", CA): v for k, v in edit.items()}
    for old, new in edit.items():
        assert old in body, old
        body = body.replace(old, new, 1)
    path = tmp_path / "bad.toml"
    path.write_text(body)
    md = FakeMD()
    with pytest.raises(SystemExit, match=message):
        df.main([str(path)], md=md, version=VERSION)
    assert md.calls == []


# --- plan and apply ----------------------------------------------------------------------------


def test_an_empty_org_plans_ten_creates_in_dependency_order(tmp_path, capsys):
    md = FakeMD()
    code, out = run(md, source_file(tmp_path), capsys=capsys)
    assert code == 0
    summary = json.loads(out.splitlines()[-1])
    assert [s["command"] for s in summary["plan"]] == ALL
    assert {s["action"] for s in summary["plan"]} == {"create"}
    assert "ingest            cdc-shop-ingest" in out and "(after apply exist)" in out
    assert "(after backfill, compact exist)" in out  # table-action
    assert not [c for c in md.calls if isinstance(c, tuple)]  # plan only


def test_apply_creates_every_flight_owner_only_then_a_rerun_is_unchanged(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    code, out = run(md, path, "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 0 and summary["result"] == "ok", summary
    assert [c[1] for c in md.calls if isinstance(c, tuple)] == ALL
    assert all(row["ok"] for row in summary["read_back"])
    ids = {c: md.by_name(f"cdc-shop-{c}") for c in ALL}
    # Ingest bakes apply's id; the action Flights bake backfill's and compact's.
    assert md.current("cdc-shop-ingest")["config"]["CDC_APPLY_FLIGHT_ID"] == ids["apply"]
    action = md.current("cdc-shop-table-action")["source_code"]
    assert ids["backfill"] in action and ids["compact"] in action
    member = md.current("cdc-shop-table-membership")["source_code"]
    assert '"dsn_env": "cdc_pg_DSN"' in member and ids["backfill"] in member
    for command in ALL:
        v = md.current(f"cdc-shop-{command}")
        assert v["source_code"].startswith("# cdc_flight Flight stub.")
        assert f"EXPECTED_SHA = {SHA!r}" in v["source_code"]
        assert v["requirements_txt"] == build_flight.requirements(SHA)
        assert v["metadata"] == {"chart": build_flight.chart(command)}
        pg = command in build_flight.PG_COMMANDS
        # The example installs anonymously: no token secret.
        assert v["flight_secret_names"] == (["cdc_pg"] if pg else [])
        assert "TOKEN" not in v["source_code"] + v["requirements_txt"]
        assert (f"PG_CA = {CA!r}" in v["source_code"]) == pg
        assert set(v["config"]) == set(df.FLIGHT_CONFIG[command])
    pre = md.current("cdc-shop-preflight")["config"]
    assert json.loads(pre["CDC_TABLES"]) == ["public.orders", "public.customers"]
    assert pre["CDC_CREATE_OBJECTS"] == "1" and pre["CDC_DSN_ENV"] == "cdc_pg_DSN"
    assert md.flights_[ids["apply"]]["summary"]["schedule_cron"] == "*/10 * * * *"
    assert md.flights_[ids["ingest"]]["summary"]["schedule_cron"] is None  # until enabled
    before = len(md.calls)
    code, out = run(md, path, "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert {s["action"] for s in summary["plan"]} == {"unchanged"}
    assert not [c for c in md.calls[before:] if isinstance(c, tuple)]


def test_a_new_package_updates_only_source_requirements_and_chart(tmp_path, capsys):
    md = FakeMD()
    run(md, source_file(tmp_path), "--apply", capsys=capsys)
    path = source_file(tmp_path)
    path.write_text(path.read_text().replace(SHA, OTHER_SHA))
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0, out
    updates = [c for c in md.calls if isinstance(c, tuple) and c[0] == "update"]
    assert [c[1] for c in updates] == ALL
    assert {c[2] for c in updates} == {("source_code", "requirements_txt")}


def test_an_override_updates_just_that_field(tmp_path, capsys):
    md = FakeMD()
    run(md, source_file(tmp_path), "--apply", capsys=capsys)
    path = source_file(
        tmp_path, **{"[ingest]": "[flights.apply]\nmax_runtime_sec = 1200\n[ingest]"}
    )
    code, out = run(md, path, capsys=capsys)
    assert (
        "apply             cdc-shop-apply                           update: max_runtime_sec" in out
    )
    run(md, path, "--apply", capsys=capsys)
    assert [c for c in md.calls if isinstance(c, tuple) and c[0] == "update"] == [
        ("update", "apply", ("max_runtime_sec",))
    ]


def test_the_ingest_schedule_follows_enabled_and_is_cleared_only_on_request(tmp_path, capsys):
    md = FakeMD()
    run(md, source_file(tmp_path), "--apply", capsys=capsys)
    on = source_file(tmp_path, name="on.toml", **{"enabled = false": "enabled = true"})
    assert run(md, on, "--apply", capsys=capsys)[0] == 0
    ingest = md.by_name("cdc-shop-ingest")
    assert md.flights_[ingest]["summary"]["schedule_cron"] == df.INGEST_SCHEDULE
    off = source_file(tmp_path)
    code, out = run(md, off, "--apply", capsys=capsys)
    assert code == 1 and "REFUSE: ingest is scheduled" in out
    assert md.flights_[ingest]["summary"]["schedule_cron"] == df.INGEST_SCHEDULE
    code, out = run(md, off, "--disable-ingest", capsys=capsys)
    assert f"update: schedule (schedule {df.INGEST_SCHEDULE} -> none)" in out
    assert run(md, off, "--apply", "--disable-ingest", capsys=capsys)[0] == 0
    summary = md.flights_[ingest]["summary"]
    assert (summary["schedule_cron"], summary["schedule_status"]) == (
        df.INGEST_SCHEDULE,
        "DISABLED",
    )
    assert {
        s["action"] for s in json.loads(run(md, off, capsys=capsys)[1].splitlines()[-1])["plan"]
    } == {"unchanged"}
    # Enabled again: the same cron, ACTIVE again.
    assert run(md, on, "--apply", capsys=capsys)[0] == 0
    assert md.flights_[ingest]["summary"]["schedule_status"] == "ACTIVE"


def test_the_destructive_flights_are_an_explicit_opt_out_and_never_deleted(tmp_path, capsys):
    md = FakeMD()
    path = source_file(tmp_path, name="optout.toml", **{"enabled = true": "enabled = false"})
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0
    assert [c[1] for c in md.calls if isinstance(c, tuple)] == CORE_AND_ACTIONS
    assert "epoch             cdc-shop-epoch                           opted out" in out
    # The opted-out log readers are declared absent, so the format-3 cutover needn't wait.
    assert md.absent == ("epoch", "delete-source")
    # Created earlier, then opted out: left alone.
    run(md, source_file(tmp_path), "--apply", capsys=capsys)
    before = len(md.flights_)
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0 and len(md.flights_) == before and "opted out" in out
    # Their Flights exist (an older build may still run them): not declared absent, and the
    # summary says the format-3 cutover waits for them.
    assert md.absent == ()
    assert '"format3_gate": "may wait for epoch, delete-source' in out


def test_the_optional_read_only_role_is_table_memberships_alone(tmp_path, capsys):
    md = FakeMD(secrets=("cdc_pg", "cdc_pg_ro", "cdc_flight_pkg"))
    path = source_file(
        tmp_path, **{'secret = "cdc_pg"': 'secret = "cdc_pg"\nmembership_secret = "cdc_pg_ro"'}
    )
    assert run(md, path, "--apply", capsys=capsys)[0] == 0
    member = md.current("cdc-shop-table-membership")
    assert member["flight_secret_names"] == ["cdc_pg_ro"]
    assert '"dsn_env": "cdc_pg_ro_DSN"' in member["source_code"]
    for command in ("preflight", "ingest", "backfill", "epoch", "delete-source"):
        v = md.current(f"cdc-shop-{command}")
        assert "cdc_pg" in v["flight_secret_names"] and "cdc_pg_ro" not in v["flight_secret_names"]
        assert "cdc_pg_ro_DSN" not in v["source_code"] + json.dumps(v["config"])
    # The read-only secret must exist too.
    missing = FakeMD(secrets=("cdc_pg", "cdc_flight_pkg"))
    with pytest.raises(SystemExit, match=r"missing Flights secret\(s\) \['cdc_pg_ro'\]"):
        df.main([str(path)], md=missing, version=VERSION)


def test_a_token_install_attaches_the_token_secret_and_needs_it(tmp_path, capsys):
    """[secrets] package (a private copy of the repository): every Flight installs with
    the token and carries its secret, and the stub hides it."""
    path = source_file(tmp_path, **WITH_TOKEN)
    assert df.load_source(path).package_secret == "cdc_flight_pkg"
    md = FakeMD()
    assert run(md, path, "--apply", capsys=capsys)[0] == 0
    for command in ALL:
        v = md.current(f"cdc-shop-{command}")
        assert v["requirements_txt"] == build_flight.requirements(SHA, token="cdc_flight_pkg")
        assert "${CDC_FLIGHT_GITHUB_TOKEN}" in v["requirements_txt"]
        assert "os.environ.pop(name, None)" in v["source_code"]
        pg = command in build_flight.PG_COMMANDS
        assert sorted(v["flight_secret_names"]) == ["cdc_flight_pkg"] + (["cdc_pg"] if pg else [])
    # The token's secret must exist; an anonymous install never asks for it.
    with pytest.raises(SystemExit, match=r"missing Flights secret\(s\) \['cdc_flight_pkg'\]"):
        df.main([str(path)], md=FakeMD(secrets=("cdc_pg",)), version=VERSION)
    anonymous = FakeMD(secrets=("cdc_pg",))
    assert run(anonymous, source_file(tmp_path, name="anon.toml"), "--apply", capsys=capsys)[0] == 0


def test_dropping_the_token_moves_every_flight_to_the_anonymous_install(tmp_path, capsys):
    """Once the repository is public, removing [secrets] updates each Flight's source,
    requirements and secrets, table-membership included, and a rerun is unchanged."""
    md = FakeMD()
    token = source_file(tmp_path, name="t.toml", **WITH_TOKEN)
    assert run(md, token, "--apply", capsys=capsys)[0] == 0
    anonymous = source_file(tmp_path)
    code, out = run(md, anonymous, capsys=capsys)
    assert code == 0 and "REFUSE" not in out
    for command in ALL:
        assert (
            "update: source_code, requirements_txt, secrets"
            in out.split(f"cdc-shop-{command} ")[1].splitlines()[0]
        )
    assert run(md, anonymous, "--apply", capsys=capsys)[0] == 0
    for command in ALL:
        v = md.current(f"cdc-shop-{command}")
        assert "cdc_flight_pkg" not in v["flight_secret_names"]
        assert v["requirements_txt"] == build_flight.requirements(SHA)
    assert "update" not in run(md, anonymous, capsys=capsys)[1]


@pytest.mark.parametrize("adopt", [[], ["--adopt"]], ids=["plain", "adopt"])
def test_a_membership_flight_is_never_re_pointed_to_another_secret(tmp_path, capsys, adopt):
    """A hardened table-membership (the read-only role) is never downgraded to the
    replication secret by a run, nor upgraded: the file must name what it uses."""
    md = FakeMD(secrets=("cdc_pg", "cdc_pg_ro", "cdc_flight_pkg"))
    hardened = source_file(
        tmp_path,
        name="ro.toml",
        **{'secret = "cdc_pg"': 'secret = "cdc_pg"\nmembership_secret = "cdc_pg_ro"'},
    )
    run(md, hardened, "--apply", capsys=capsys)
    one_role = source_file(tmp_path)
    code, out = run(md, one_role, *adopt, capsys=capsys)
    assert code == 1
    assert "REFUSE: it reads the PostgreSQL secret cdc_pg_ro, the file says cdc_pg" in out
    table = [line for line in out.splitlines() if "REFUSE" in line and not line.startswith("{")]
    assert len(table) == 1 and "table-membership" in table[0]  # only table-membership
    assert md.current("cdc-shop-table-membership")["flight_secret_names"] == ["cdc_pg_ro"]
    # The other way round too.
    md2 = FakeMD(secrets=("cdc_pg", "cdc_pg_ro", "cdc_flight_pkg"))
    run(md2, one_role, "--apply", capsys=capsys)
    code, out = run(md2, hardened, *adopt, capsys=capsys)
    assert (
        code == 1
        and "REFUSE: it reads the PostgreSQL secret cdc_pg, the file says cdc_pg_ro" in out
    )


@pytest.mark.parametrize(
    "extra, message",
    [
        ('membership_secret = "cdc_pg"', "is the replication secret"),
        ('membership_secret = "cdc_flight_pkg"', "secrets.package must differ"),
        ('membership_key = "DSN"', "needs postgres.membership_secret"),
        (
            'membership_secret = "cdc_pg_ro"\nmembership_key = "URL"',
            "membership_key must end in DSN",
        ),
    ],
)
def test_bad_membership_settings_are_refused(tmp_path, extra, message):
    path = source_file(
        tmp_path, **{'secret = "cdc_pg"': f'secret = "cdc_pg"\n{extra}'}, **WITH_TOKEN
    )
    with pytest.raises(df.SourceError, match=message):
        df.load_source(path)


# --- refusals --------------------------------------------------------------------------------


def test_the_wrong_org_is_refused_before_anything_else(tmp_path):
    md = FakeMD(org="someone-else")
    with pytest.raises(SystemExit, match="signed in to the organization 'someone-else'"):
        df.main([str(source_file(tmp_path))], md=md, version=VERSION)
    assert md.calls == ["user_info"]


def test_a_missing_secret_is_refused_by_name(tmp_path):
    md = FakeMD(secrets=("cdc_flight_pkg",))
    with pytest.raises(SystemExit, match=r"missing Flights secret\(s\) \['cdc_pg'\]"):
        df.main([str(source_file(tmp_path))], md=md, version=VERSION)
    assert not [c for c in md.calls if isinstance(c, tuple)]


def test_someone_elses_flight_grantees_and_foreign_flights_are_refused(tmp_path, capsys):
    path = source_file(tmp_path)
    md = FakeMD()
    md.add("cdc-shop-compact", owner="colleague")
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 1 and "REFUSE: a Flight of that name is someone else's" in out
    assert not [c for c in md.calls if isinstance(c, tuple)]  # nothing changed at all

    md = FakeMD()
    run(md, path, "--apply", capsys=capsys)
    md.grants[md.by_name("cdc-shop-quarantine")] = 1
    code, out = run(md, path, capsys=capsys)
    assert code == 1 and "REFUSE: it has grantees" in out

    md = FakeMD()
    md.add("cdc-shop-apply", source_code="# a hand-made Flight\n")
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 1 and "pass --adopt" in out
    code, out = run(md, path, "--apply", "--adopt", capsys=capsys)
    assert code == 0, out
    assert md.current("cdc-shop-apply")["source_code"].startswith("# cdc_flight Flight stub.")


def test_another_sources_flights_are_not_recognised(tmp_path, capsys):
    """A file for shop2 whose names point at shop's Flights: every one is refused, so a
    typo can't move another source's Flights (CDC_SOURCE_ID or OWNER source_id)."""
    md = FakeMD()
    run(md, source_file(tmp_path), "--apply", capsys=capsys)
    other = source_file(tmp_path, **{'source = "shop"': 'source = "shop2"'})
    other.write_text(
        other.read_text() + "".join(f'\n[flights.{c}]\nname = "cdc-shop-{c}"\n' for c in ALL)
    )
    code, out = run(md, other, capsys=capsys)
    assert code == 1 and out.count("REFUSE: it belongs to source 'shop'") == len(ALL)


def test_two_of_my_flights_with_one_name_are_refused(tmp_path, capsys):
    md = FakeMD()
    md.add("cdc-shop-backfill")
    md.add("cdc-shop-backfill")
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    assert code == 1 and "REFUSE: you own two Flights of that name" in out


def test_apply_needs_the_approved_digest_and_refuses_a_changed_plan(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    with pytest.raises(SystemExit, match="needs --expect"):
        df.main([str(path), "--apply"], md=md, version=VERSION)
    code, out = run(md, path, capsys=capsys)
    approved = re.search(r"^plan digest: (\w+)$", out, re.M).group(1)
    # The package changes after the plan was approved: same actions, different content.
    path.write_text(path.read_text().replace(SHA, OTHER_SHA))
    with pytest.raises(SystemExit, match="differs from the approved one"):
        df.main([str(path), "--apply", "--expect", approved], md=md, version=VERSION)
    assert not [c for c in md.calls if isinstance(c, tuple)]
    # A Flight appearing meanwhile changes the plan too.
    path.write_text(path.read_text().replace(OTHER_SHA, SHA))
    md.add("cdc-shop-apply", source_code="# appeared meanwhile\n")
    with pytest.raises(SystemExit, match="differs from the approved one"):
        df.main([str(path), "--apply", "--adopt", "--expect", approved], md=md, version=VERSION)


def test_adopt_never_takes_another_sources_or_commands_flight(tmp_path, capsys):
    md = FakeMD()
    run(md, source_file(tmp_path), "--apply", capsys=capsys)
    md.add("cdc-shop2-apply", source_code="# hand-made\n", config={"CDC_SOURCE_ID": "shop"})
    md.add("cdc-shop2-compact", source_code=md.current("cdc-shop-apply")["source_code"],
           config={"CDC_SOURCE_ID": "shop2"})  # fmt: skip
    md.add("cdc-shop2-quarantine", source_code=md.current("cdc-shop-quarantine")["source_code"])
    other = source_file(tmp_path, name="shop2.toml", **{'source = "shop"': 'source = "shop2"'})
    code, out = run(md, other, "--adopt", capsys=capsys)
    assert "cdc-shop2-apply                          REFUSE: it belongs to source 'shop'" in out
    assert "cdc-shop2-compact                        REFUSE: it is a apply stub" in out
    assert "cdc-shop2-quarantine                     REFUSE: it belongs to source 'shop'" in out


def test_one_listing_page_or_a_refusal(tmp_path, capsys, monkeypatch):
    class Con:
        description = [("flight_id",), ("flight_name",), ("owner_name",)]

        def __init__(self, rows):
            self.rows = rows

        def execute(self, sql, params):
            assert '"OFFSET" := 0' in sql
            return self

        def fetchall(self):
            return self.rows

    monkeypatch.setattr(df.MD, "LIMIT", 3)
    assert len(df.MD(Con([("a", "x", "o"), ("b", "y", "o")])).flights(True)) == 2
    with pytest.raises(SystemExit, match="one page of 3"):
        df.MD(Con([("a", "x", "o")] * 3)).flights(True)
    with pytest.raises(SystemExit, match="one page"):
        df.MD(Con([("a", "x", "o"), ("a", "x", "o")])).flights(True)


@pytest.mark.parametrize(
    "value",
    ["public.eyewear_inventory_snapshots", "public." + "t" * 63, "reporting.EyeballMetrics_2026"],
)
def test_ordinary_names_are_not_mistaken_for_credentials(tmp_path, value):
    body = EXAMPLE.read_text().replace("0123456789abcdef0123456789abcdef01234567", SHA)
    body = body.replace('pg_ca = "rds-global"', f'pg_ca = "{CA}"')
    body = body.replace('"public.orders"', f'"{value}"')
    path = tmp_path / "names.toml"
    path.write_text(body)
    assert value in df.load_source(path).tables


@pytest.mark.parametrize(
    "value",
    [
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.sig",
        "AKIAIOSFODNN7EXAMPLE",
        "x" * 64,
        "host=db password=hunter2",
    ],
)
def test_credential_shapes_are_refused(tmp_path, value):
    body = EXAMPLE.read_text().replace("0123456789abcdef0123456789abcdef01234567", SHA)
    body = body.replace('pg_ca = "rds-global"', f'pg_ca = "{CA}"')
    body = body.replace('secret = "cdc_pg"', f'secret = "cdc_pg"\nslot = "{value}"')
    path = tmp_path / "secret.toml"
    path.write_text(body)
    with pytest.raises(df.SourceError, match="credential"):
        df.load_source(path)


# --- the SQL ---------------------------------------------------------------------------------


class Recorder:
    def __init__(self):
        self.statements = []
        self.description = [("x",)]

    def execute(self, sql, params):
        self.statements.append((sql, params))
        return self

    def fetchall(self):
        return []


def test_every_statement_binds_one_value_per_placeholder(tmp_path):
    src = df.load_source(source_file(tmp_path))
    d = df.desired(src, "apply", {}, VERSION)
    con = Recorder()
    md = df.MD(con)
    md.create(d)
    md.update(str(uuid.uuid4()), d, ["source_code", "config", "schedule", "instance", "secrets"])
    md.update(str(uuid.uuid4()), d, ["max_runtime_sec"])
    for sql, params in con.statements:
        assert sql.count("?") == len(params), sql
        assert "source_code := ?" not in sql or "metadata := MAP {'chart': ?}" in sql
    create, full, small = con.statements
    assert "schedule_cron := ?" in create[0] and "instance_type := ?" in create[0]
    assert "metadata" not in small[0] and "max_runtime_sec" in small[0]
    # No timestamp columns are fetched (DuckDB needs pytz for TIMESTAMPTZ).
    assert not any("SELECT *" in sql for sql, _ in con.statements)
    # Never a grant or a run, and no Flight is deleted.
    for sql, _ in con.statements:
        assert not re.search(r"GRANT|RUN_FLIGHT|DELETE", sql, re.I)


# --- cdc_ops.flights (the Flight ids, written after a clean read-back) ---------------------


def test_apply_registers_every_flight_after_a_clean_read_back(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    code, out = run(md, path, "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 0 and summary["registry"] == "written", summary
    [(source, rows, package, version)] = md.registered
    assert (source, package, version) == ("shop", SHA, VERSION)
    assert [r["command"] for r in rows] == ALL
    for r in rows:
        assert r["id"] == md.by_name(r["name"]) and r["version"] == 1
    # An unchanged re-apply still registers: how an existing source gets its rows.
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0 and len(md.registered) == 2


def test_a_plan_never_registers(tmp_path, capsys):
    md = FakeMD()
    assert run(md, source_file(tmp_path), capsys=capsys)[0] == 0
    assert md.registered == []


def test_a_failed_read_back_skips_the_registry(tmp_path, capsys, monkeypatch):
    md = FakeMD()
    monkeypatch.setattr(df, "read_back", lambda md, src, version: (False, []))
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 1 and summary["result"] == "read_back_failed"
    assert summary["registry"] == "skipped:read_back_failed" and md.registered == []


def test_a_registry_failure_fails_the_deploy_by_type_only(tmp_path, capsys):
    md = FakeMD()
    md.registry = RuntimeError("secret detail")
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 1 and summary["result"] == "registry_failed"
    assert summary["registry"] == "failed:RuntimeError" and "secret detail" not in out


def test_a_missing_cdc_ops_is_reported_not_created(tmp_path, capsys):
    md = FakeMD()
    md.registry = "skipped:no_database"
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 0 and summary["registry"] == "skipped:no_database"
    assert "cdc_ops doesn't exist" in out


def test_register_replaces_only_its_sources_rows(tmp_path):
    import duckdb

    from cdc_flight.ops_schema import FLIGHTS

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_ops")
    md = df.MD(con)

    def row(command, version=1):
        return dict(command=command, id=str(uuid.uuid4()), name=f"cdc-x-{command}", version=version)

    assert md.register("other", [row("apply")], SHA, VERSION, "owner@example.com") == "written"
    first = [row("apply"), row("epoch")]
    assert md.register("shop", first, SHA, VERSION, "owner@example.com") == "written"
    columns = [c for c, _ in (x.split(" ", 1) for x in
               FLIGHTS["flights"].split(",PRIMARY KEY")[0].split(","))]  # fmt: skip
    assert [r[0] for r in con.execute("DESCRIBE cdc_ops.main.flights").fetchall()] == columns
    # Re-deployed without epoch (opted out), with a new apply version: replaced whole.
    second = [row("apply", version=2)]
    assert md.register("shop", second, OTHER_SHA, "0.0.2", "owner@example.com") == "written"
    rows = con.execute(
        "SELECT source_id, command, flight_id, flight_name, flight_version, package, "
        "package_version, written_at IS NOT NULL, written_by = 'owner@example.com' "
        "FROM cdc_ops.main.flights ORDER BY ALL"
    ).fetchall()
    other = con.execute("SELECT flight_id FROM cdc_ops.main.flights WHERE source_id='other'")
    assert rows == [
        ("other", "apply", other.fetchone()[0], "cdc-x-apply", 1, SHA, VERSION, True, True),
        ("shop", "apply", second[0]["id"], "cdc-x-apply", 2, OTHER_SHA, "0.0.2", True, True),
    ]


def test_register_rolls_back_a_partial_write(tmp_path):
    import duckdb

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_ops")
    md = df.MD(con)
    good = dict(command="apply", id=str(uuid.uuid4()), name="cdc-shop-apply", version=1)
    md.register("shop", [good], SHA, VERSION, "owner@example.com")
    with pytest.raises(duckdb.Error):  # the same command twice: the primary key refuses
        md.register(
            "shop",
            [dict(good, version=2), dict(good, version=3)],
            SHA,
            VERSION,
            "owner@example.com",
        )
    assert con.execute("SELECT flight_version FROM cdc_ops.main.flights").fetchall() == [(1,)]


def test_register_reports_the_original_error_when_rollback_cannot_run():
    """A COMMIT that fails ends the transaction; the ROLLBACK that follows would raise
    "no transaction is active" and hide the COMMIT's error type."""
    import duckdb

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_ops")

    class Failing:
        def __init__(self, con):
            self.con = con

        def execute(self, sql, params=()):
            if sql == "COMMIT":
                self.con.execute("ROLLBACK")  # the transaction is gone, as after a failed COMMIT
                raise ConnectionError("commit lost")
            return self.con.execute(sql, params)

        def __getattr__(self, name):
            return getattr(self.con, name)

    md = df.MD(Failing(con))
    row = dict(command="apply", id=str(uuid.uuid4()), name="cdc-shop-apply", version=1)
    with pytest.raises(ConnectionError, match="commit lost"):
        md.register("shop", [row], SHA, VERSION, "owner@example.com")


def test_record_releases_writes_the_levels_in_the_sources_change_log(monkeypatch):
    """MD.record_releases on a real (local) store: each read-back stamped command at the
    deployed release's level (never this code's STAMP), in one transaction; no change log yet is skipped; a failure leaves
    nothing behind."""
    import duckdb

    from cdc_flight.core.log.retention_common import TABLES
    from cdc_flight.core.ops import releases

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_internal")
    md = df.MD(con)
    # A release behind this code: every level below this code's STAMP.
    release = dict(
        log_readers=list(releases.LOG_READERS),
        levels={c: releases.STAMP[c] - 1 for c in releases.LOG_READERS},
    )
    rows = [dict(command=c, id=f"id-{c}") for c in (*releases.LOG_READERS, "preflight")]
    assert md.record_releases("shop", rows, release) == "skipped:no_store"  # no schema, no table
    con.execute('CREATE SCHEMA cdc_internal."shop"')
    con.execute(TABLES["releases"].replace("{s}", 'cdc_internal."shop".'))
    assert md.record_releases("shop", rows, release) == "written"
    got = con.execute(
        'SELECT command,keyless_guard,flight_id FROM cdc_internal."shop".releases ORDER BY 1'
    ).fetchall()
    assert got == sorted(
        (c, releases.STAMP[c] - 1, f"id-{c}") for c in releases.LOG_READERS
    )  # preflight is unstamped: skipped
    con.execute('DELETE FROM cdc_internal."shop".releases')

    original = releases.record_deployed

    def boom(execute, command, flight_id, level):
        if command == "backfill":
            raise RuntimeError("second write fails")
        return original(execute, command, flight_id, level)

    monkeypatch.setattr(releases, "record_deployed", boom)
    with pytest.raises(RuntimeError, match="second write fails"):
        md.record_releases("shop", rows, release)
    assert con.execute('SELECT count(*) FROM cdc_internal."shop".releases').fetchone() == (0,)


def test_record_releases_records_only_this_packages_level(monkeypatch, tmp_path):
    """The releases module record_releases imports must resolve inside this cdc_flight, at any
    depth (core/ops since 0.4.0); a copy anywhere else, a sibling whose path only starts with
    the package root's text included, is refused before anything is read or written."""
    import duckdb

    from cdc_flight.core.ops import releases

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_internal")
    md = df.MD(con)
    assert md.record_releases("shop", [], {}) == "skipped:no_store"  # this package's own module
    root = df.origin.HERE.parent.resolve()
    shadows = (
        tmp_path / "cdc_flight/core/ops/releases.py",
        root.with_name(root.name + "_old") / "core/ops/releases.py",
    )
    for shadow in shadows:
        monkeypatch.setattr(releases, "__file__", str(shadow))
        with pytest.raises(RuntimeError, match="cdc_flight is imported from") as raised:
            md.record_releases("shop", [], {})
        assert str(shadow) in str(raised.value) and str(root) in str(raised.value)


# --- a PyPI release as `package` --------------------------------------------------------


def test_a_release_package_installs_from_pypi(tmp_path, capsys, monkeypatch):
    checked = []
    monkeypatch.setattr(df.build_flight, "on_pypi", checked.append)
    md, path = FakeMD(), source_file(tmp_path, **{SHA: "0.1.0"})
    assert df.load_source(path).package == "0.1.0"
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0, out
    for command in ALL:
        v = md.current(f"cdc-shop-{command}")
        assert v["requirements_txt"] == "motherduck-cdc-flight==0.1.0\n"
        assert "EXPECTED_SHA = None\n" in v["source_code"]
        assert "cdc_flight_pkg" not in v["flight_secret_names"]
    assert set(checked) == {"0.1.0"}  # every plan checked PyPI


def test_a_release_pypi_does_not_serve_is_refused_before_any_change(tmp_path, monkeypatch):
    def unpublished(version):
        raise ValueError(f"--package {version}: not on PyPI (HTTP 404); publish it first")

    monkeypatch.setattr(df.build_flight, "on_pypi", unpublished)
    md = FakeMD()
    with pytest.raises(SystemExit, match="not on PyPI"):
        run(md, source_file(tmp_path, **{SHA: "0.1.0"}))
    assert md.flights_ == {} and "user_info" not in md.calls  # before connecting


def test_a_release_package_takes_no_token_secret(tmp_path):
    path = source_file(tmp_path, **{SHA: "0.1.0", **WITH_TOKEN})
    with pytest.raises(df.SourceError, match="PyPI release installs anonymously"):
        df.load_source(path)


@pytest.mark.parametrize(
    "package", ["0.1", "v0.1.0", "0.1.0-rc1", "0.1.0RC1", "0.1.0a1", "0.1.0.dev1", "main"]
)
def test_a_package_is_a_commit_or_a_release(tmp_path, package):
    with pytest.raises(df.SourceError, match="or a PyPI release X.Y.Z"):
        df.load_source(source_file(tmp_path, **{SHA: package}))


def test_the_dropped_columns_default_is_baked_into_apply_and_table_action_only(tmp_path):
    """[apply] dropped_columns: absent or "retire" leaves every stub as before; "remove"
    bakes it into the apply and table-action stubs, never a config key; anything else is
    refused before any network call."""
    plain = df.load_source(source_file(tmp_path))
    assert plain.dropped_columns is None  # not stated: the pinned release's default
    uncommented = {'# [apply]\n# dropped_columns = "retire"': '[apply]\ndropped_columns = "remove"'}
    removed = df.load_source(source_file(tmp_path, name="remove.toml", **uncommented))
    assert removed.dropped_columns == "remove"
    ids = {c: str(uuid.UUID(int=i + 1)) for i, c in enumerate(df.ORDER)}
    for command in df.ORDER:
        before = df.desired(plain, command, ids, VERSION)
        after = df.desired(removed, command, ids, VERSION)
        baked = command in ("apply", "table-action")
        assert ("DROPPED_COLUMNS = 'remove'" in after.source_code) is baked, command
        assert (before.source_code == after.source_code) is not baked, command
        assert "DROPPED_COLUMNS" not in before.source_code
        assert before.config == after.config  # never a Flight config key
    bad = {'# [apply]\n# dropped_columns = "retire"': '[apply]\ndropped_columns = "drop"'}
    with pytest.raises(df.SourceError, match="apply.dropped_columns must be one of"):
        df.load_source(source_file(tmp_path, name="bad.toml", **bad))


SOFT = {'# [apply]\n# dropped_columns = "retire"': '[apply]\ndeletes = "soft"'}


def test_the_deletes_default_is_baked_into_apply_and_table_action_only(tmp_path):
    """[apply] deletes: absent or "hard" leaves every stub as before; "soft" bakes it into
    the apply, backfill and table-action stubs (backfill resolves a new generation's
    setting), never a config key; anything else is refused."""
    plain = df.load_source(source_file(tmp_path))
    assert plain.deletes is None
    soft = df.load_source(source_file(tmp_path, name="soft.toml", **SOFT))
    assert soft.deletes == "soft"
    ids = {c: str(uuid.UUID(int=i + 1)) for i, c in enumerate(df.ORDER)}
    for command in df.ORDER:
        before = df.desired(plain, command, ids, VERSION)
        after = df.desired(soft, command, ids, VERSION)
        baked = command in ("apply", "backfill", "table-action")
        assert ("DELETES = 'soft'" in after.source_code) is baked, command
        assert (before.source_code == after.source_code) is not baked, command
        assert df.baked_deletes(after.source_code) == ("soft" if baked else "hard")
        assert before.config == after.config  # never a Flight config key
    bad = {'# [apply]\n# dropped_columns = "retire"': '[apply]\ndeletes = "purge"'}
    with pytest.raises(df.SourceError, match="apply.deletes must be one of"):
        df.load_source(source_file(tmp_path, name="bad.toml", **bad))


def test_a_changed_deletes_default_is_named_in_the_plan_and_its_digest(tmp_path, capsys):
    """The deployed apply stub bakes one default and the file now says the other: the
    plan's apply line names the consequence (approved texts), and the digest covers it.
    A first deploy (nothing deployed) or an unchanged default names nothing."""
    md = FakeMD()
    soft = source_file(tmp_path, name="soft.toml", **SOFT)
    code, out = run(md, soft, capsys=capsys)
    assert code == 0 and df.DELETES_TO_SOFT not in out  # creates: no deployed default
    assert run(md, soft, "--apply", capsys=capsys)[0] == 0
    code, out = run(md, soft, capsys=capsys)
    assert code == 0 and df.DELETES_TO_HARD not in out
    hard = source_file(tmp_path)
    code, out = run(md, hard, capsys=capsys)
    lines = [line for line in out.splitlines() if df.DELETES_TO_HARD in line]
    assert code == 0 and len(lines) == 1 and lines[0].split()[0] == "apply", out
    step = next(s for s in df.plan(md, df.load_source(hard), VERSION) if s.command == "apply")
    assert step.warning == df.DELETES_TO_HARD
    assert step.key()[-1] == df.DELETES_TO_HARD  # in the digest
    assert run(md, hard, "--apply", capsys=capsys)[0] == 0
    assert df.DELETES_TO_HARD not in run(md, hard, capsys=capsys)[1]  # now deployed hard
    code, out = run(md, soft, capsys=capsys)  # hard -> soft: one-way
    lines = [line for line in out.splitlines() if df.DELETES_TO_SOFT in line]
    assert code == 0 and len(lines) == 1 and lines[0].split()[0] == "apply", out
    step = next(s for s in df.plan(md, df.load_source(soft), VERSION) if s.command == "apply")
    assert step.key()[-1] == df.DELETES_TO_SOFT


HOLD_BOTH = {
    '# [apply]\n# dropped_columns = "retire"': '[apply]\ntype_widening = "hold"\ntable_renames = "hold"'
}


def test_the_schema_policy_defaults_are_baked_into_apply_and_table_action_only(tmp_path):
    """[apply] type_widening and table_renames: absent or the defaults (in_place, follow)
    leave every stub as before; "hold" bakes each into the apply and table-action stubs,
    never a config key; anything else is refused."""
    plain = df.load_source(source_file(tmp_path))
    assert (plain.type_widening, plain.table_renames) == (None, None)
    held = df.load_source(source_file(tmp_path, name="held.toml", **HOLD_BOTH))
    assert (held.type_widening, held.table_renames) == ("hold", "hold")
    ids = {c: str(uuid.UUID(int=i + 1)) for i, c in enumerate(df.ORDER)}
    for command in df.ORDER:
        before = df.desired(plain, command, ids, VERSION)
        after = df.desired(held, command, ids, VERSION)
        baked = command in ("apply", "table-action", "table-membership")
        # A default bakes nothing, so a default stub is the stub of a build before them.
        assert "TYPE_WIDENING" not in before.source_code, command
        assert "TABLE_RENAMES" not in before.source_code, command
        assert ("TYPE_WIDENING = 'hold'" in after.source_code) is baked, command
        assert ("TABLE_RENAMES = 'hold'" in after.source_code) is baked, command
        assert (before.source_code == after.source_code) is not baked, command
        assert df.baked_schema_policy(after.source_code) == (
            {"type_widening": "hold", "table_renames": "hold"}
            if baked
            else {"type_widening": "in_place", "table_renames": "follow"}
        )
        assert before.config == after.config  # never a Flight config key
    for key, value in (("type_widening", "follow"), ("table_renames", "in_place")):
        bad = {'# [apply]\n# dropped_columns = "retire"': f'[apply]\n{key} = "{value}"'}
        with pytest.raises(df.SourceError, match=f"apply.{key} must be one of"):
            df.load_source(source_file(tmp_path, name=f"bad_{key}.toml", **bad))


def test_a_changed_schema_policy_default_is_named_in_the_plan_and_its_digest(tmp_path, capsys):
    """The deployed apply stub bakes one default and the file now says the other: the plan's
    apply line names each change (the approved texts; the two that turn a policy on always
    carry the gate clause), and the digest covers them. The table-action line names the
    baked change as a note. A first deploy names nothing."""
    md = FakeMD()
    held = source_file(tmp_path, name="held.toml", **HOLD_BOTH)
    code, out = run(md, held, capsys=capsys)
    assert code == 0 and "source default for" not in out  # creates: no deployed default
    assert run(md, held, "--apply", capsys=capsys)[0] == 0
    plain = source_file(tmp_path)
    code, out = run(md, plain, capsys=capsys)
    turned_on = [
        df.SCHEMA_POLICY_LINES[("type_widening", "in_place")],
        df.SCHEMA_POLICY_LINES[("table_renames", "follow")],
    ]
    assert all(line.endswith(df.SCHEMA_FOLLOW_CLAUSE) for line in turned_on)
    apply_line = next(line for line in out.splitlines() if line.split()[0] == "apply")
    assert all(line in apply_line for line in turned_on), out
    step = next(s for s in df.plan(md, df.load_source(plain), VERSION) if s.command == "apply")
    assert step.warning == "; ".join(turned_on)
    assert step.key()[-1] == "; ".join(turned_on)  # in the digest
    action = next(
        s for s in df.plan(md, df.load_source(plain), VERSION) if s.command == "table-action"
    )
    assert action.changes == ("type widening hold -> in_place", "table renames hold -> follow")
    assert run(md, plain, "--apply", capsys=capsys)[0] == 0
    assert "source default for" not in run(md, plain, capsys=capsys)[1]
    code, out = run(md, held, capsys=capsys)  # back to hold: no gate clause
    step = next(s for s in df.plan(md, df.load_source(held), VERSION) if s.command == "apply")
    assert step.warning == "; ".join(
        [
            df.SCHEMA_POLICY_LINES[("type_widening", "hold")],
            df.SCHEMA_POLICY_LINES[("table_renames", "hold")],
        ]
    )
    assert df.SCHEMA_FOLLOW_CLAUSE not in step.warning


# --- the release levels (recorded after a clean read-back) --------------------------------


def test_apply_records_every_deployed_flights_release_level(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    code, out = run(md, path, "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 0 and summary["releases"] == "written", summary
    assert md.recorded == [("shop", ALL)]  # record_deployed skips the unstamped ones
    assert run(md, path, capsys=capsys)[0] == 0 and len(md.recorded) == 1  # a plan: none


def test_a_failed_read_back_records_no_release_level(tmp_path, capsys, monkeypatch):
    md = FakeMD()
    monkeypatch.setattr(df, "read_back", lambda md, src, version: (False, []))
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 1 and summary["releases"] == "skipped:read_back_failed" and md.recorded == []


def test_a_release_record_failure_fails_the_deploy_by_type_only(tmp_path, capsys):
    md = FakeMD()
    md.releases = RuntimeError("secret detail")
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 1 and summary["result"] == "releases_failed"
    assert summary["releases"] == "failed:RuntimeError" and "secret detail" not in out


# --- alerting: the schedule columns and [alerts] (docs/alerting.md) ------------------------


@pytest.mark.parametrize(
    "cron, interval",
    [
        ("*/3 * * * *", 180),
        ("*/10 * * * *", 600),
        ("0 * * * *", 3600),
        ("17 3 * * *", 86400),
        ("0 */6 * * *", 21600),
        ("5,35 * * * *", 1800),
        ("0-59/15 * * * *", 900),
        ("*/7 * * * *", 420),  # uneven (56 -> 0 is a 4 min gap): its largest gap, 7 min
        ("0,10 * * * *", 3000),  # 10 then 50 min
        ("0 9-17 * * *", 57600),  # hourly 9-17, then 16 h overnight
        ("0 3 * * 1", None),  # a weekday field: inferred
        ("0 3 1 * *", None),
        ("x * * * *", None),
        ("*/0 * * * *", None),
        (None, None),
    ],
)
def test_cron_interval(cron, interval):
    assert df.cron_interval(cron) == interval


def test_registry_rows_carry_the_schedule(tmp_path):
    src = df.load_source(source_file(tmp_path))
    rows = [dict(command=c, name=c, id="x", version=1) for c in ALL]
    got = {r["command"]: (r["schedule"], r["interval_s"]) for r in df.registry_rows(src, rows)}
    # The example deploys ingest disabled (setup step 7): unscheduled, never "unknown".
    assert got["ingest"] == ("none", None)
    assert got["apply"] == ("*/10 * * * *", 600)
    assert got["epoch"] == ("none", None)
    enabled = df.load_source(source_file(tmp_path, **{"enabled = false": "enabled = true"}))
    got = {r["command"]: r["schedule"] for r in df.registry_rows(enabled, rows)}
    assert got["ingest"] == df.INGEST_SCHEDULE


ALERTS = """
[alerts]
muted_until = 2026-12-01T06:00:00Z
[alerts.mirror_behind]
threshold = 30
[alerts.replica_lag]
enabled = false
[alerts.slot_lost]
muted_until = 2026-12-01T07:00:00+01:00
"""


def test_alerts_parse_into_settings_rows(tmp_path):
    src = df.load_source(source_file(tmp_path, text=EXAMPLE.read_text() + ALERTS))
    import datetime

    utc = datetime.timezone.utc
    assert src.alerts == (
        ("*", None, True, datetime.datetime(2026, 12, 1, 6, tzinfo=utc)),
        ("mirror_behind", 30.0, True, None),
        ("replica_lag", None, False, None),
        ("slot_lost", None, True, datetime.datetime(2026, 12, 1, 6, tzinfo=utc)),
    )
    assert df.load_source(source_file(tmp_path)).alerts == ()


@pytest.mark.parametrize(
    "extra, message",
    [
        ("[alerts.nope]\nthreshold = 1", "unknown alert rule"),
        ("[alerts.slot_lost]\nthreshold = 1", "has no threshold"),
        ("[alerts.mirror_behind]\nthreshold = -1", "finite number >= 0"),
        ("[alerts.mirror_behind]\nthreshold = true", "finite number >= 0"),
        ("[alerts.mirror_behind]\nwindow = 1", "unknown key"),
        ("[alerts.mirror_behind]\nenabled = 1", "enabled"),
        ("[alerts]\nmuted_until = 2026-12-01T06:00:00", "offset"),
        ('[alerts]\nmuted_until = "tomorrow"', "offset"),
        ("[alerts.mirror_behind]\nthreshold = nan", "finite"),
        ("[alerts.mirror_behind]\nthreshold = inf", "finite"),
        ("[alerts.wal_retained]\nthreshold = 7", "from 0 to 1 "),
        ("[alerts.storage_budget]\nthreshold = 150", "from 0 to 100 "),
        ("[alerts.ingest_failing]\nthreshold = 2.5", "whole number of runs"),
    ],
)
def test_bad_alerts_are_refused_before_any_network_call(tmp_path, extra, message):
    path = source_file(tmp_path, text=EXAMPLE.read_text() + "\n" + extra + "\n")
    md = FakeMD()
    with pytest.raises(SystemExit, match=message):
        df.main([str(path)], md=md, version=VERSION)
    assert md.calls == []


def test_apply_passes_the_schedule_and_alerts_to_the_registry(tmp_path, capsys):
    md = FakeMD()
    path = source_file(tmp_path, text=EXAMPLE.read_text() + ALERTS)
    code, _ = run(md, path, "--apply", capsys=capsys)
    assert code == 0
    [(_, rows, _, _)] = md.registered
    assert {r["command"]: r["schedule"] for r in rows}["ingest"] == "none"
    assert [a[0] for a in md.alerts] == ["*", "mirror_behind", "replica_lag", "slot_lost"]


def test_register_writes_flights_and_alert_settings(tmp_path):
    """MD.register against a local DuckDB file as cdc_ops: an older flights table gains the
    columns, and each deploy replaces the source's rows (a dropped rule goes back to default)."""
    import duckdb

    path = tmp_path / "ops.duckdb"
    con = duckdb.connect()
    con.execute(f"ATTACH '{path}' AS cdc_ops")
    # A flights table as a deploy before these columns made it.
    con.execute(
        "CREATE TABLE cdc_ops.flights (source_id VARCHAR,command VARCHAR,flight_id VARCHAR,"
        "flight_name VARCHAR,flight_version INTEGER,package VARCHAR,package_version VARCHAR,"
        "written_at TIMESTAMPTZ,written_by VARCHAR,PRIMARY KEY(source_id,command))"
    )
    con.execute("INSERT INTO cdc_ops.flights (source_id, command) VALUES ('other', 'ingest')")
    md = df.MD(con)
    rows = [dict(command="ingest", id="i", name="n-i", version=1, schedule="none", interval_s=None),
            dict(command="apply", id="a", name="n-a", version=2, schedule="*/10 * * * *", interval_s=600)]  # fmt: skip
    alerts = (("*", None, True, None), ("mirror_behind", 30.0, True, None))
    assert md.register("shop", rows, SHA, VERSION, "owner", alerts) == "written"
    assert md.register("shop", rows, SHA, VERSION, "owner", alerts[1:]) == "written"
    got = con.execute(
        "SELECT source_id, command, schedule, interval_s FROM cdc_ops.flights ORDER BY ALL"
    ).fetchall()
    assert got == [("other", "ingest", None, None), ("shop", "apply", "*/10 * * * *", 600),
                   ("shop", "ingest", "none", None)]  # fmt: skip
    got = con.execute(
        "SELECT source_id, rule, threshold, enabled, written_by FROM cdc_ops.alert_settings"
    ).fetchall()
    assert got == [("shop", "mirror_behind", 30.0, True, "owner")]


def test_a_growth_percentage_may_pass_100(tmp_path):
    extra = "\n[alerts.storage_growth]\nthreshold = 300\n"
    src = df.load_source(source_file(tmp_path, text=EXAMPLE.read_text() + extra))
    assert src.alerts == (("storage_growth", 300.0, True, None),)


def test_alerts_are_in_the_plan_and_its_digest(tmp_path, capsys):
    """A mute or a disabled rule is approved like a Flight change: printed in the plan, and in
    the digest, so --expect refuses a file whose [alerts] changed after approval. A file
    without [alerts] keeps the digest it had before alerting existed."""
    md = FakeMD()
    plain = source_file(tmp_path)
    code, out = run(md, plain, capsys=capsys)
    assert code == 0 and "alerts: defaults" in out
    plain_digest = re.search(r"^plan digest: (\w+)$", out, re.M).group(1)
    steps = df.plan(md, df.load_source(plain), VERSION)
    assert plain_digest == df.digest("my-org", steps) == df.digest("my-org", steps, ())

    muted = source_file(tmp_path, text=EXAMPLE.read_text() + ALERTS, name="muted.toml")
    code, out = run(md, muted, capsys=capsys)
    assert "alerts: * muted_until=2026-12-01T06:00:00+00:00" in out
    assert "alerts: replica_lag enabled=false" in out
    assert "alerts: mirror_behind threshold=30" in out
    assert json.loads(out.splitlines()[-1])["alerts"][0].startswith("alerts: *")
    muted_digest = re.search(r"^plan digest: (\w+)$", out, re.M).group(1)
    assert muted_digest != plain_digest
    # The approved plan had no [alerts]; the file gained a mute since: refused, nothing written.
    with pytest.raises(SystemExit, match="differs from the approved"):
        df.main([str(muted), "--apply", "--expect", plain_digest], md=md, version=VERSION)
    assert md.registered == []


def test_the_digest_tells_close_thresholds_apart():
    one = (("wal_retained_bytes", 1234567.0, True, None),)
    two = (("wal_retained_bytes", 1234568.0, True, None),)
    assert df.alert_lines(one) == df.alert_lines(two)  # the plan's text rounds
    assert df.digest("o", [], one) != df.digest("o", [], two)


def test_apply_installs_the_alerts_view_best_effort(tmp_path, capsys):
    md = FakeMD()
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    assert code == 0 and json.loads(out.splitlines()[-1])["alerts_view"] == "created"
    md.view = RuntimeError("secret detail")
    code, out = run(md, source_file(tmp_path), "--apply", capsys=capsys)
    summary = json.loads(out.splitlines()[-1])
    assert code == 0 and summary["alerts_view"] == "failed:RuntimeError" and "secret" not in out


def test_install_alerts_view_on_a_local_cdc_ops(tmp_path):
    """MD.install_alerts_view against a local file: created once, then current; the
    connection's current database is unchanged."""
    import duckdb

    from cdc_flight import alert_view
    from cdc_flight.core.ops import ops

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    ops.Ops(con, None, None, "cdc_ops")._schema({}, bootstrap=True)
    md = df.MD(con)
    assert md.install_alerts_view() == "created"
    assert md.install_alerts_view() == "current"
    assert con.execute("SELECT current_database()").fetchone()[0] == "memory"
    assert alert_view.installed_version(con, "cdc_ops") == alert_view.VERSION
    assert con.execute("SELECT count(*) FROM cdc_ops.main.alerts").fetchone()[0] == 0


def test_register_keeps_schedule_since_while_the_schedule_is_unchanged(tmp_path):
    import duckdb

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_ops")
    md = df.MD(con)

    def row(schedule):
        return dict(
            command="ingest", id="i", name="n", version=1, schedule=schedule, interval_s=None
        )

    def since():
        return con.execute("SELECT epoch(schedule_since) FROM cdc_ops.main.flights").fetchone()[0]

    md.register("shop", [row("none")], SHA, VERSION, "owner")
    con.execute(
        "UPDATE cdc_ops.main.flights SET schedule_since = TIMESTAMPTZ '2026-01-01 00:00:00+00'"
    )
    first = since()
    md.register("shop", [row("none")], SHA, VERSION, "owner")
    assert since() == first  # unchanged: kept
    md.register("shop", [row("*/3 * * * *")], SHA, VERSION, "owner")
    assert since() > first  # none -> cron: now


def test_the_notifier_id_reaches_the_kicking_flights(tmp_path, capsys):
    """Ingest, apply and backfill get CDC_NOTIFY_FLIGHT_ID in config, epoch gets it in its
    OWNER; with no notifier deployed, none does. It's desired content, so in the digest."""
    md, path = FakeMD(), source_file(tmp_path)
    _, out = run(md, path, capsys=capsys)
    plain = re.search(r"^plan digest: (\w+)$", out, re.M).group(1)
    notify = str(uuid.uuid4())
    md.notify_id = notify
    _, out = run(md, path, capsys=capsys)
    assert re.search(r"^plan digest: (\w+)$", out, re.M).group(1) != plain
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0
    for command in ("ingest", "apply", "backfill"):
        assert md.current(f"cdc-shop-{command}")["config"]["CDC_NOTIFY_FLIGHT_ID"] == notify
    assert notify in md.current("cdc-shop-epoch")["source_code"]
    assert "CDC_NOTIFY_FLIGHT_ID" not in md.current("cdc-shop-compact")["config"]


def test_notify_flight_id_reads_cdc_ops(tmp_path):
    import duckdb

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    md = df.MD(con)
    assert md.notify_flight_id() == ""  # no flights table yet
    con.execute(
        "CREATE TABLE cdc_ops.main.flights (source_id VARCHAR, command VARCHAR, flight_id VARCHAR)"
    )
    assert md.notify_flight_id() == ""
    con.execute(
        "INSERT INTO cdc_ops.main.flights VALUES ('shop', 'apply', 'a'), ('*', 'notify', 'n')"
    )
    assert md.notify_flight_id() == "n"


# --- [logs]: the run logs' setting, baked into every stub -----------------------------------


def test_logs_are_baked_into_every_stub_and_never_a_config_key(tmp_path):
    """[logs] (on by default, 7 days) bakes `run_logs.bake(LOGS_DAYS)` into every stub;
    `enabled = false` leaves every stub as an unbaked one. Never a Flight config key, so no
    runner can turn logs off or shorten the retention."""
    on = df.load_source(source_file(tmp_path))
    assert (on.logs_enabled, on.logs_days, on.baked_logs_days) == (True, 7, 7)
    absent = df.load_source(
        source_file(tmp_path, name="absent.toml", **{"[logs]\nenabled = true\ndays = 7": ""})
    )
    assert (absent.logs_enabled, absent.baked_logs_days) == (True, 7)  # the default: on, 7 days
    off = df.load_source(
        source_file(
            tmp_path, name="off.toml", **{"[logs]\nenabled = true": "[logs]\nenabled = false"}
        )
    )
    assert off.baked_logs_days is None
    three = df.load_source(source_file(tmp_path, name="three.toml", **{"days = 7": "days = 3"}))
    ids = {c: str(uuid.UUID(int=i + 1)) for i, c in enumerate(df.ORDER)}
    for command in df.ORDER:
        baked = df.desired(on, command, ids, VERSION)
        plain = df.desired(off, command, ids, VERSION)
        assert "LOGS_DAYS = 7\n" in baked.source_code, command
        assert "LOGS_DAYS = 3\n" in df.desired(three, command, ids, VERSION).source_code
        assert "LOGS_DAYS" not in plain.source_code and "run_logs" not in plain.source_code
        assert baked.config == plain.config  # never a Flight config key
        assert not [k for k in baked.config if "LOGS" in k]


@pytest.mark.parametrize("days", ["0", "31", "true", '"7"', "7.0"])
def test_a_bad_logs_days_is_refused_before_any_network_call(tmp_path, days):
    path = source_file(tmp_path, **{"days = 7": f"days = {days}"})
    with pytest.raises(df.SourceError, match="logs.days must be a whole number of days"):
        df.load_source(path)


def test_logs_enabled_must_be_a_bool_and_unknown_keys_are_refused(tmp_path):
    with pytest.raises(df.SourceError, match="logs.enabled must be true or false"):
        df.load_source(source_file(tmp_path, **{"enabled = true\ndays": 'enabled = "yes"\ndays'}))
    with pytest.raises(df.SourceError, match=r"unknown key\(s\) in \[logs\]"):
        df.load_source(source_file(tmp_path, name="k.toml", **{"days = 7": "days = 7\nlevel = 1"}))


def test_register_records_the_logs_setting(tmp_path):
    """cdc_ops.flights gains logs_enabled and logs_days (an older table is extended), so the
    Dive tells 'logs off' from 'no lines yet'."""
    import duckdb

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    con.execute(
        "CREATE TABLE cdc_ops.flights (source_id VARCHAR,command VARCHAR,flight_id VARCHAR,"
        "flight_name VARCHAR,flight_version INTEGER,package VARCHAR,package_version VARCHAR,"
        "written_at TIMESTAMPTZ,written_by VARCHAR,PRIMARY KEY(source_id,command))"
    )
    on = df.load_source(source_file(tmp_path))
    off = df.load_source(
        source_file(
            tmp_path, name="off.toml", **{"[logs]\nenabled = true": "[logs]\nenabled = false"}
        )
    )
    base = [dict(command="ingest", id="i", name="n-i", version=1)]
    md = df.MD(con)
    assert md.register("shop", df.registry_rows(on, base), SHA, VERSION, "owner") == "written"
    assert md.register("lake", df.registry_rows(off, base), SHA, VERSION, "owner") == "written"
    got = con.execute(
        "SELECT source_id, logs_enabled, logs_days FROM cdc_ops.flights ORDER BY ALL"
    ).fetchall()
    assert got == [("lake", False, None), ("shop", True, 7)]


# --- a deleted source id (delete-source's tombstone) ---------------------------------------------


def test_a_deleted_source_is_refused_and_names_the_flag(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    md.deleted = True
    with pytest.raises(SystemExit, match="--reuse-deleted-source shop"):
        run(md, path, capsys=capsys)
    assert md.flights_ == {} and md.registered == []
    md.deleted = RuntimeError("cdc_ops unreachable")
    with pytest.raises(SystemExit, match="couldn't read cdc_ops.deleted_sources"):
        run(md, path, capsys=capsys)


def test_reusing_a_deleted_id_is_in_the_plan_and_its_digest(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    code, plain = run(md, path, capsys=capsys)
    assert code == 0 and "clear deleted-source record" not in plain
    md.deleted = True
    code, out = run(md, path, "--reuse-deleted-source", "shop", capsys=capsys)
    assert code == 0 and "  clear deleted-source record for shop\n" in out
    digest_of = lambda text: re.search(r"^plan digest: (\w+)$", text, re.M).group(1)  # noqa: E731
    assert digest_of(out) != digest_of(plain)
    assert json.loads(out.splitlines()[-1])["clear_deleted_source"] == "shop"
    # A digest approved without the flag doesn't apply it (and vice versa).
    with pytest.raises(SystemExit, match="plan differs"):
        df.main(
            [str(path), "--apply", "--expect", digest_of(plain), "--reuse-deleted-source", "shop"],
            md=md,
            version=VERSION,
        )
    code, _ = run(md, path, "--apply", "--reuse-deleted-source", "shop", capsys=capsys)
    assert code == 0 and md.reused == [True]


@pytest.mark.parametrize(
    "lifecycle,refused",
    [
        ("deleted", "store still reads deleted"),
        (RuntimeError("timeout"), "couldn't read the source's store"),
    ],
)
def test_reuse_is_refused_while_the_store_reads_deleted_or_cant_be_read(
    tmp_path, capsys, lifecycle, refused
):
    md, path = FakeMD(), source_file(tmp_path)
    md.deleted, md.lifecycle = True, lifecycle
    with pytest.raises(SystemExit, match=refused):
        run(md, path, "--reuse-deleted-source", "shop", capsys=capsys)


@pytest.mark.parametrize("lifecycle", ["absent", None])  # gone, or recreated (registered)
def test_reuse_is_allowed_once_the_store_is_gone_or_recreated(tmp_path, capsys, lifecycle):
    md, path = FakeMD(), source_file(tmp_path)
    md.deleted, md.lifecycle = True, lifecycle
    code, out = run(md, path, "--reuse-deleted-source", "shop", capsys=capsys)
    assert code == 0 and "clear deleted-source record for shop" in out


def test_the_flag_must_name_this_files_deleted_source(tmp_path, capsys):
    md, path = FakeMD(), source_file(tmp_path)
    md.deleted = True
    with pytest.raises(SystemExit, match="other isn't this file's source"):
        run(
            md,
            path,
            "--reuse-deleted-source",
            "shop",
            "--reuse-deleted-source",
            "other",
            capsys=capsys,
        )
    md.deleted = False
    with pytest.raises(SystemExit, match="isn't a deleted source"):
        run(md, path, "--reuse-deleted-source", "shop", capsys=capsys)


def test_register_clears_the_tombstone_and_writers_resume_only_then(tmp_path):
    """MD.register(reuse=True) deletes the tombstone row in the registry's transaction;
    until then every Ops writer skips the source."""
    import duckdb

    from cdc_flight.core.ops.ops import Ops

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    assert Ops(con, "memory", "x").report({}, lambda: None) == "written"  # the bootstrap
    con.execute("INSERT INTO cdc_ops.main.deleted_sources VALUES ('shop', current_timestamp, 'r')")
    md = df.MD(con)
    assert md.deleted_source("shop") and not md.deleted_source("lake")
    assert Ops(con, "memory", "shop").report({}, lambda: None) == "skipped:deleted"
    src = df.load_source(source_file(tmp_path))
    rows = df.registry_rows(src, [dict(command="ingest", id="i", name="n-i", version=1)])
    assert md.register("shop", rows, SHA, VERSION, "owner", reuse=True) == "written"
    assert not md.deleted_source("shop")
    assert Ops(con, "memory", "shop").report({}, lambda: None) == "written"


def test_store_lifecycle_reads_absent_or_the_lifecycle(tmp_path):
    import duckdb

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'store.duckdb'}' AS cdc_internal")
    md = df.MD(con)
    md._rows = lambda sql, params=(): (
        [dict(x=1)] if "md_all_databases" in sql else df.MD._rows(md, sql, params)
    )
    assert md.store_lifecycle("shop") == "absent"  # no schema
    con.execute("CREATE SCHEMA cdc_internal.shop")
    con.execute("CREATE TABLE cdc_internal.shop.source (id INTEGER, lifecycle VARCHAR)")
    assert md.store_lifecycle("shop") == "absent"  # no row
    con.execute("INSERT INTO cdc_internal.shop.source VALUES (1, 'deleted')")
    assert md.store_lifecycle("shop") == "deleted"


@pytest.mark.parametrize("runtime,ok", [(299, False), (300, True), (600, True)])
def test_delete_source_needs_room_for_its_wait_and_cleanup(tmp_path, runtime, ok):
    text = EXAMPLE.read_text() + f"\n[flights.delete-source]\nmax_runtime_sec = {runtime}\n"
    path = source_file(tmp_path, text=text)
    if ok:
        assert df.load_source(path).flights["delete-source"].max_runtime_sec == runtime
    else:
        with pytest.raises(df.SourceError, match="at least 300: it waits up to 120 s"):
            df.load_source(path)


def test_other_flights_keep_the_60_second_floor(tmp_path):
    text = EXAMPLE.read_text() + "\n[flights.epoch]\nmax_runtime_sec = 60\n"
    assert df.load_source(source_file(tmp_path, text=text)).flights["epoch"].max_runtime_sec == 60


def test_a_release_candidate_is_a_release(tmp_path, capsys, monkeypatch):
    """0.3.0rc1 (PEP 440's canonical form): pinned from PyPI like a final release, never
    taken for a commit."""
    monkeypatch.setattr(df.build_flight, "on_pypi", lambda version: None)
    md, path = FakeMD(), source_file(tmp_path, **{SHA: "0.3.0rc1"})
    assert df.load_source(path).package == "0.3.0rc1"
    assert build_flight.released("0.3.0rc1") and build_flight.released("0.3.0")
    code, out = run(md, path, "--apply", capsys=capsys)
    assert code == 0, out
    v = md.current("cdc-shop-ingest")
    assert v["requirements_txt"] == "motherduck-cdc-flight==0.3.0rc1\n"
    assert "EXPECTED_SHA = None\n" in v["source_code"]


@pytest.mark.parametrize("notify", ["", "11111111-1111-1111-1111-111111111111"])
def test_plan_source_is_the_plan_a_deploy_prints(tmp_path, capsys, monkeypatch, notify):
    """Another preview of a source (plan_source) can't approve anything a deploy wouldn't."""
    md, path = FakeMD(), source_file(tmp_path)
    monkeypatch.setattr(md, "notify_flight_id", lambda: notify, raising=False)
    code, out = run(md, path, capsys=capsys)
    planned = df.plan_source(md, df.load_source(path), VERSION)
    assert f"plan digest: {planned.digest}\n" in out
    assert planned.src.notify_flight == notify


def test_execute_writes_only_the_steps_it_is_given_and_stops_at_its_guard(tmp_path):
    md = FakeMD()
    src = df.load_source(source_file(tmp_path))
    steps = df.plan_source(md, src, "0.0.1").steps
    two = [s for s in steps if s.action == "create"][:2]
    seen = []

    def guard(step, d):
        seen.append((step.command, d.name))
        if len(seen) == 2:
            raise RuntimeError("stop")

    with pytest.raises(RuntimeError, match="stop"):
        df.execute(md, src, "0.0.1", two, guard=guard)
    assert seen == [(s.command, s.name) for s in two]
    assert [f["summary"]["flight_name"] for f in md.flights_.values()] == [two[0].name]
