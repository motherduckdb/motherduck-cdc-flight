"""cdc-flight-deploy setup (deploy/setup_cli.py): the client runs the org's Setup Flight and
prints each run's full result. It finds the Flight by its org-wide registry row, sends every
config key, refuses what the Flight surely would before any run, never puts a refused answer
in a run's config, and makes every change a second invocation with the dry run's preview."""

import io
import json

import pytest

from cdc_flight.deploy import main as deploy_main
from cdc_flight.deploy import setup_cli

FLIGHT = "00000000-0000-4000-8000-0000000000aa"
ANSWERS = {
    "provider": "rds", "host": "db.example.internal", "port": 5432, "database": "shop",
    "tables": [["public", "orders"]], "mode": "primary", "source_id": "shop",
    "dive_visibility": "owner", "region": "us-east-1",
}  # fmt: skip


class Con:
    """Answers the client's four statements: the registry, a run, its state, its last line."""

    def __init__(self, results, flight=FLIGHT):
        self.results = list(results)  # one (status, exit, result) per run, in order
        self.flight, self.runs, self.sql = flight, [], []

    def execute(self, sql, params=None):
        self.sql.append(sql)
        if sql == "SELECT current_user":
            return Rows([("owner",)])
        if sql == setup_cli.FIND:
            if self.flight is None:
                raise RuntimeError("Catalog Error: Table with name flights does not exist")
            return Rows([(self.flight,)])
        if sql == setup_cli.RUN:
            flight, keys, values = params
            assert flight == self.flight or self.flight is None
            self.runs.append(dict(zip(keys, values)))
            return Rows([(f"run-{len(self.runs)}", len(self.runs))])
        status, code, result = self.results[len(self.runs) - 1]
        if sql == setup_cli.STATE:
            return Rows([(status, code)])
        if sql == setup_cli.LAST_LINES:
            # newest first: the result line, then the run's earlier output
            return Rows(([] if result is None else [(json.dumps(result),)]) + [("plain output",)])
        raise AssertionError(sql)


class Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def ok(result):
    return ("SUCCEEDED", 0, result)


def cli(argv, con, **kw):
    out = io.StringIO()
    code = setup_cli.main(argv, con=con, out=out, sleep=lambda s: None, **kw)
    return code, out.getvalue()


def sent(con, key):
    return [r[key] for r in con.runs]


def test_the_command_is_listed():
    assert deploy_main.COMMANDS["setup"][0] == "setup_cli"
    assert "setup" in deploy_main.usage()


def test_every_run_sends_every_key_and_a_fresh_request_id():
    con = Con([ok({"status": "done", "run_id": "run-1"})])
    code, _ = cli(["reach", "--source", "shop"], con)
    assert code == 0
    assert list(con.runs[0]) == list(setup_cli.KEYS)
    assert {k: v for k, v in con.runs[0].items() if v and k != "CDC_REQUEST_ID"} == {
        "CDC_ACTION": "reach", "CDC_SOURCE_ID": "shop",
    }  # fmt: skip
    con2 = Con([ok({"status": "done"})])
    cli(["reach", "--source", "shop"], con2)
    assert con.runs[0]["CDC_REQUEST_ID"] != con2.runs[0]["CDC_REQUEST_ID"]


def test_back_to_takes_the_server_steps_number_or_id_and_sends_a():
    """Step 2 (docs/setup.md's number) and A (its id) are the same step; the run gets "A", which
    a Flight of an earlier release also knows."""
    for given in ("2", "A"):
        con = Con([ok({"status": "done", "code": "back_to_a"})])
        code, _ = cli(["status", "--source", "shop", "--back-to", given, "--items", "slots"], con)
        assert code == 0 and sent(con, "CDC_BACK_TO") == ["A"]
    with pytest.raises(SystemExit):
        cli(["status", "--source", "shop", "--back-to", "B", "--items", "slots"], Con([]))


def test_status_prints_each_backfill_line_before_the_result():
    lines = [
        "Setup is done. The backfills are copying the tables: 0 of 2 copied.",
        "The backfill is copying the table public.a: 2 of ~8 chunks.",
        "The backfill of the table public.b is waiting to start.",
    ]
    con = Con([ok({"status": "done", "action": "status", "backfill_lines": lines})])
    code, out = cli(["status", "--source", "shop"], con)
    assert code == 0
    assert out.startswith("outcome: ok\n" + "".join(f"  {line}\n" for line in lines) + "{")


def test_start_is_two_invocations_the_plan_then_the_approved_run():
    plan = {
        "status": "would", "run_id": "run-1", "confirm": "a" * 64,
        "plan_lines": ['flight: "Ingest" Flight: create'],
    }  # fmt: skip
    con = Con([ok(plan)])
    code, out = cli(["start", "--source", "shop"], con)
    assert code == 0 and sent(con, "CDC_DRY_RUN") == ["1"]
    assert sent(con, "CDC_DRAFT_SHA256") == [""]  # blank: the source's latest draft
    assert '"Ingest" Flight: create' in out
    assert f"--source shop --preview run-1 --confirm {'a' * 64}" in out
    con = Con([ok({"status": "done", "code": "start_ok"})])
    code, out = cli(["start", "--source", "shop", "--preview", "run-1", "--confirm", "a" * 64], con)
    assert code == 0 and len(con.runs) == 1
    assert (
        con.runs[0]["CDC_DRY_RUN"],
        con.runs[0]["CDC_PREVIEW_ID"],
        con.runs[0]["CDC_CONFIRM"],
    ) == ("", "run-1", "a" * 64)
    assert "To run it" not in out


def test_check_and_discard_preview_first():
    con = Con([ok({"status": "would", "run_id": "run-1"})])
    cli(["check", "--source", "shop"], con)
    assert sent(con, "CDC_DRY_RUN") == ["1"]
    con = Con([ok({"status": "would", "run_id": "run-1"})])
    code, out = cli(["discard", "--source", "shop", "--confirm", "DISCARD shop"], con)
    assert sent(con, "CDC_CONFIRM") == ["DISCARD shop"] and sent(con, "CDC_DRY_RUN") == ["1"]
    assert '--preview run-1 --confirm "DISCARD shop"' in out


def test_draft_checks_the_answers_before_any_run(tmp_path):
    bad = dict(ANSWERS, host="postgres://u:secret-value@db/shop")
    path = tmp_path / "answers.json"
    path.write_text(json.dumps(bad))
    con = Con([])
    with pytest.raises(SystemExit) as e:
        cli(["draft", "--source", "shop", "--answers", str(path)], con)
    assert "host" in str(e.value) and "secret-value" not in str(e.value)
    assert con.runs == [] and con.sql == []  # nothing reached MotherDuck


def test_draft_is_its_dry_run_then_its_real_run(tmp_path):
    path = tmp_path / "answers.json"
    path.write_text(json.dumps(ANSWERS))
    con = Con(
        [ok({"status": "would", "run_id": "run-1"}), ok({"status": "done", "code": "draft_ok"})]
    )
    code, out = cli(["draft", "--source", "shop", "--answers", str(path)], con)
    assert code == 0
    assert sent(con, "CDC_DRY_RUN") == ["1", ""] and sent(con, "CDC_PREVIEW_ID") == ["", "run-1"]
    assert (
        json.loads(con.runs[0]["CDC_ANSWERS"]) == ANSWERS == json.loads(con.runs[1]["CDC_ANSWERS"])
    )
    # a refused dry run stops there
    con = Con([("SUCCEEDED", 2, {"status": "refused", "code": "answers_refused"})])
    assert cli(["draft", "--source", "shop", "--answers", str(path)], con)[0] == 2
    assert len(con.runs) == 1


def test_without_the_setup_flight_only_bootstrap_runs():
    con = Con([], flight=None)
    with pytest.raises(SystemExit, match=r'No "Setup" Flight is registered in cdc_ops\.flights'):
        cli(["status"], con)
    assert con.runs == []
    created = []
    con = Con([ok({"status": "done"})], flight=None)

    def create(c, registered=None):
        created.append(c)
        return FLIGHT

    code, _ = cli(
        ["bootstrap", "--visibility", "owner", "--confirm", "BOOTSTRAP Example"], con, create=create
    )
    assert code == 0 and created == [con]
    assert (con.runs[0]["CDC_ACTION"], con.runs[0]["CDC_VISIBILITY"], con.runs[0]["CDC_CONFIRM"], con.runs[0]["CDC_DRY_RUN"]) == (
        "bootstrap", "owner", "BOOTSTRAP Example", "",
    )  # fmt: skip


@pytest.mark.parametrize(
    "argv, message",
    [
        (["reach"], "--source is required"),
        (["bootstrap", "--visibility", "owner"], "--confirm"),
        (["draft", "--source", "shop"], "--answers is required"),
        (["reach", "--source", "shop", "--preview", "run-1"], "--preview applies to"),
        (["start", "--source", "shop", "--preview", "run-1"], "needs --confirm"),
        (["discard", "--source", "shop"], "--confirm"),
        (["status", "--back-to", "A"], "go together"),
    ],
)
def test_sure_refusals_happen_before_any_run(argv, message):
    con = Con([])
    with pytest.raises(SystemExit, match=message):
        cli(argv, con)
    assert con.sql == []


def test_no_argument_takes_a_secret():
    flags = {a for action in setup_cli.parser()._actions for a in action.option_strings}
    assert not {f for f in flags if any(w in f for w in ("password", "token", "dsn", "secret"))}


def test_outcomes_follow_the_exit_code_and_a_stuck_run_times_out():
    for status, code, expected in [
        ("SUCCEEDED", 0, 0),
        ("FAILED", 2, 2),
        ("FAILED", 3, 3),
        ("FAILED", 1, 1),
    ]:
        con = Con([(status, code, {"status": "x"})])
        assert cli(["status"], con)[0] == expected
    con = Con([("RUNNING", None, None)])
    ticks = iter(range(0, 10_000, 10))
    outcome, result = setup_cli.run(
        con,
        FLIGHT,
        setup_cli.config("status"),
        wait_s=30,
        sleep=lambda s: None,
        clock=lambda: next(ticks),
    )
    assert outcome == "timeout" and result == {"run_id": "run-1", "run_number": 1}
    # a last line that isn't JSON (the run died before printing its result): failed, never a crash
    con = Con([("SUCCEEDED", 0, None)])
    assert setup_cli.run(con, FLIGHT, setup_cli.config("status"), sleep=lambda s: None) == (
        "failed",
        None,
    )


def test_bootstrap_creates_the_setup_flight_from_the_installed_release(monkeypatch):
    """The Flight runs the CLI's own release (definition(v, v)); one that already exists under
    the name, owned by this user, is reused, never duplicated."""
    from cdc_flight.deploy import deploy_flights, origin, setup_flight

    v = "0.5.0"
    assert setup_flight.definition(v, v).requirements_txt.strip() == f"motherduck-cdc-flight=={v}"
    monkeypatch.setattr(origin, "installed_version", lambda: v)
    listed, created = [], []

    class MD:
        def __init__(self, con):
            pass

        def flights(self, owner_only):
            assert owner_only
            return list(listed)

        def create(self, d):
            created.append(d)
            listed.append({"flight_id": FLIGHT, "flight_name": d.name})

        def state(self, flight_id):  # the reused Flight is already on this release
            d = created[-1]
            return {"schedule_cron": None}, dict(
                source_code=d.source_code, requirements_txt=d.requirements_txt, config=d.config,
                flight_secret_names=[], max_runtime_sec=d.max_runtime_sec,
                metadata={"chart": d.chart},
            )  # fmt: skip

        def update(self, flight_id, d, fields):
            raise AssertionError(f"updated {fields}")

    monkeypatch.setattr(deploy_flights, "MD", MD)
    assert setup_cli.create_flight(object()) == FLIGHT
    assert [d.name for d in created] == [setup_flight.NAME]
    assert created[0].requirements_txt.strip() == f"motherduck-cdc-flight=={v}"
    assert not created[0].secrets and not created[0].schedule
    # again: the existing Flight, no second create
    assert setup_cli.create_flight(object()) == FLIGHT and len(created) == 1


def test_bootstrap_refuses_a_non_release_install(monkeypatch):
    from cdc_flight.deploy import origin

    def refuse():
        raise origin.OriginError("refused: installed from a local path")

    monkeypatch.setattr(origin, "installed_version", refuse)
    with pytest.raises(SystemExit, match="setup bootstrap: refused: installed from a local path"):
        setup_cli.create_flight(object())


def test_a_refused_run_says_so_without_echoing_the_error():
    """MotherDuck refusing the run (a too-long answers config, say): the error's type only, never
    its message, which could quote the config."""

    class Refusing(Con):
        def execute(self, sql, params=None):
            if sql == setup_cli.RUN:
                raise RuntimeError(
                    "Invalid Input Error: config value 'db.example.internal' too long"
                )
            return super().execute(sql, params)

    with pytest.raises(SystemExit) as e:
        cli(["reach", "--source", "shop"], Refusing([]))
    assert str(e.value) == (
        'setup: MotherDuck didn\'t start the run of the "Setup" Flight (RuntimeError). A very long '
        "answers file can "
        "exceed MotherDuck's limit on a run's config."
    )
    assert "db.example.internal" not in str(e.value)


def test_expect_user_refuses_another_user_before_anything_runs():
    """--expect-user, as the deploy tools take it: a token for anyone else (another org's, say)
    is refused before the Flight is looked up, created or run."""
    con = Con([ok({"status": "done"})])
    with pytest.raises(
        SystemExit, match=r"^connected as 'owner', not --expect-user 'carlin_demo': refusing$"
    ):
        cli(["reach", "--source", "shop", "--expect-user", "carlin_demo"], con)
    assert con.sql == ["SELECT current_user"] and con.runs == []
    created = []
    con = Con([], flight=None)
    with pytest.raises(SystemExit, match="refusing"):
        cli(
            [
                "bootstrap",
                "--visibility",
                "owner",
                "--confirm",
                "BOOTSTRAP Example",
                "--expect-user",
                "x",
            ],
            con,
            create=lambda c: created.append(c),
        )
    assert created == [] and con.runs == []
    # the right user runs as before; without the flag, nothing is checked
    con = Con([ok({"status": "done"})])
    assert cli(["reach", "--source", "shop", "--expect-user", "owner"], con)[0] == 0
    assert con.sql[0] == "SELECT current_user" and len(con.runs) == 1
    con = Con([ok({"status": "done"})])
    assert cli(["reach", "--source", "shop"], con)[0] == 0
    assert "SELECT current_user" not in con.sql


def test_releases_order_numerically_with_candidates_before_their_release():
    """PEP 440's order for the forms the stubs bake (X.Y.Z, X.Y.ZrcN), never string order;
    anything else (a dev or local version) can't be compared."""
    order = ["0.4.2", "0.5.0rc1", "0.5.0rc2", "0.5.0rc10", "0.5.0", "0.5.1", "0.10.0", "1.0.0rc1"]
    keys = [setup_cli.release_key(v) for v in order]
    assert keys == sorted(keys) and len(set(keys)) == len(keys)
    assert sorted(order) != order  # string order would get these wrong
    for other in ("0.5.0.dev3", "0.5.0+local", "0.5", "v0.5.0", "", None):
        assert setup_cli.release_key(other) is None


def test_only_bootstrap_creates_or_changes_the_setup_flight():
    """Every other action runs the registered Flight as it is: no create, no update."""
    con = Con([ok({"status": "ok"})])

    def create(c, registered=None):
        raise AssertionError("an action other than bootstrap reached create_flight")

    code, _ = cli(["status"], con, create=create)
    assert code == 0 and len(con.runs) == 1
