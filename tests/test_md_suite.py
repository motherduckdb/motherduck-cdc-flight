"""Real process groups exercise success, stuck calls, and stuck teardown cheaply."""

import importlib.util
import json
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import md_policy
import pytest
from test_md_policy import policy_probe  # noqa: F401

spec = importlib.util.spec_from_file_location(
    "md_suite", Path(__file__).resolve().parents[1] / "scripts/md_suite.py"
)
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


# The watchdog's timings in these tests (supervise's soft, force and limit), and its poll step
# (supervise_all sleeps at most 0.1 s between checks).
SOFT, FORCE, LIMIT, POLL = 0.4, 0.7, 1.0, 0.1
# supervise returns by LIMIT + POLL of the test process's own time. A loaded CI runner can stall
# that process (once, a PG13 shard: 2.008 s for a 0.8 s case), so the bound allows SLACK more;
# a watchdog that waited for a stuck child would take the child's 30 s.
SLACK = 3.0
BOUND = LIMIT + POLL + SLACK
# Each stuck child prints its pid first: its process group (start_new_session) must be gone.
PID = "import os; print(os.getpid(), flush=True); "


def group_gone(pid, wait=1.0):
    """The group is gone, or goes within `wait` (a SIGKILLed group can take a moment to reap)."""
    deadline = time.monotonic() + wait
    while runner.group_alive(pid):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.02)
    return True


def run(script, tmp_path):
    log = tmp_path / "child.log"
    start = time.monotonic()
    with log.open("w", buffering=1) as output:
        code, cancelled = runner.supervise(
            [sys.executable, "-c", script],
            env=os.environ.copy(),
            output=output,
            started=start,
            soft=SOFT,
            force=FORCE,
            limit=LIMIT,
        )
    return code, cancelled, time.monotonic() - start, log.read_text()


def test_success_is_green_and_a_failed_child_is_not(tmp_path):
    assert run("pass", tmp_path)[:2] == (0, False)
    assert run("raise SystemExit(3)", tmp_path)[:2] == (3, False)


@pytest.mark.parametrize(
    "script",
    [
        PID + "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)",
        PID
        + "import signal,time; signal.signal(signal.SIGTERM, lambda *a: time.sleep(30)); time.sleep(30)",
        # The worker survives its controller; the outer supervisor still owns its group.
        PID
        + 'import subprocess,sys; subprocess.Popen([sys.executable,"-c","import time; time.sleep(30)"])',
    ],
)
def test_watchdog_bounds_a_stuck_call_or_teardown_or_orphan(script, tmp_path):
    code, cancelled, elapsed, text = run(script, tmp_path)
    assert code == 124 and cancelled
    assert elapsed < BOUND, (elapsed, BOUND)
    assert "stop" in text
    pid = int(text.split()[0])
    assert group_gone(pid), f"the stuck child's process group {pid} outlived the watchdog"


def test_after_a_stall_past_the_limit_the_killed_child_is_reaped(tmp_path, monkeypatch):
    """A stall that carries one poll from before the force stop to past the limit: supervise
    SIGKILLs and returns through the limit branch, and must still reap the child, or its zombie
    keeps the process group alive. The stall is a module-local shim of md_suite's `time`."""
    stalled = []

    def sleep(seconds):
        if not stalled:
            stalled.append(seconds)
            seconds = LIMIT + 0.2
        time.sleep(seconds)

    monkeypatch.setattr(runner, "time", SimpleNamespace(monotonic=time.monotonic, sleep=sleep))
    script = (
        PID + "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"
    )
    code, cancelled, elapsed, text = run(script, tmp_path)
    assert stalled and code == 124 and cancelled
    assert LIMIT <= elapsed < BOUND, elapsed
    assert "forced stop" in text  # the SIGKILL came in the same pass as the limit
    assert group_gone(int(text.split()[0]), wait=0), "the killed child was left unreaped"


def test_resource_journal_retains_only_unreleased_names(tmp_path):
    (tmp_path / "1.jsonl").write_text(
        "\n".join(
            [
                '{"kind":"motherduck","name":"owned","event":"allocated"}',
                '{"kind":"motherduck","name":"owned","event":"released"}',
                '{"kind":"postgres_namespace","name":"own_schema","event":"allocated"}',
            ]
        )
    )
    assert runner.pending_resources(tmp_path) == [
        {"kind": "postgres_namespace", "name": "own_schema"}
    ]


def test_a_deadline_is_failure_even_when_the_child_exits_zero_on_term(tmp_path):
    script = "import signal,sys,time; signal.signal(signal.SIGTERM, lambda *a: sys.exit(0)); time.sleep(30)"
    assert run(script, tmp_path)[:2] == (124, True)


def test_a_truncated_allocation_record_cannot_be_green(tmp_path):
    (tmp_path / "1.jsonl").write_text('{"kind":"motherduck",')
    assert runner.pending_resources(tmp_path) == [
        {"kind": "incomplete_journal", "name": "1.jsonl:0"}
    ]


def test_the_remote_phase_spreads_the_budget_across_four_workers(policy_probe, monkeypatch):  # noqa: F811
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")
    path = policy_probe.path / "test_cases.py"
    text = path.read_text().replace(
        "import pytest", "import pytest,os,time\nfrom pathlib import Path", 1
    )
    text = text.replace(
        "(stores): pass",
        '(stores):\n if stores == "motherduck":\n  with open("md-workers", "a") as out: out.write(os.environ["PYTEST_XDIST_WORKER"] + "\\n")\n  time.sleep(0.02)',
    )
    text += "\n" + "\n".join(f"def test_local_extra_{n}(): pass" for n in range(400))
    path.write_text(text)
    command = runner.pytest_command(sys.executable, "remote")
    ids = [
        row["nodeid"] for row in json.loads((policy_probe.path / "md_allowlist.json").read_text())
    ]
    # The real allowlist's ids end the command; the probe has its own.
    args = command[3 : len(command) - md_policy.BUDGET] + ids
    result = policy_probe.runpytest_subprocess(*args)
    result.assert_outcomes(passed=md_policy.BUDGET)
    workers = (policy_probe.path / "md-workers").read_text().splitlines()
    assert len(workers) == md_policy.BUDGET and set(workers) == {"gw0", "gw1", "gw2", "gw3"}

    local = runner.pytest_command(sys.executable, "local")[3:]
    monkeypatch.delenv("CDC_TEST_MD")
    result = policy_probe.runpytest_subprocess(*local)
    # Under xdist the controller doesn't collect, so the summary has no deselected count;
    # md-workers shows no remote case ran.
    result.assert_outcomes(passed=md_policy.BUDGET + 2 + 400)
    assert len((policy_probe.path / "md-workers").read_text().splitlines()) == md_policy.BUDGET


def test_the_phase_commands_and_environments():
    remote = runner.pytest_command("py", "remote")
    local = runner.pytest_command("py", "local")
    allowlist = sorted(md_policy.allowlist())
    assert remote[remote.index("-n") + 1] == "4" and local[local.index("-n") + 1] == "6"
    assert "--md-suite" in remote and "--md-suite-phase=remote" in remote
    assert sorted(a for a in remote if "::" in a) == allowlist
    assert "--md-suite" not in local and "--md-suite-phase=local" in local
    assert not [a for a in local if "::" in a]
    for command in (remote, local):
        assert "-x" in command and "--max-worker-restart=0" in command

    base = {
        "MOTHERDUCK_TOKEN": "t",
        "motherduck_token": "t",
        "Motherduck_Token": "t",
        "CDC_TEST_MD": "1",
        "CDC_TEST_PG_DSN": "dsn",
        "MD_SUITE_STARTED": "1",
    }
    assert runner.phase_env(base, "local") == {"CDC_TEST_PG_DSN": "dsn", "MD_SUITE_STARTED": "1"}
    assert runner.phase_env({**base, "CDC_TEST_MD": "0"}, "remote")["CDC_TEST_MD"] == "1"


def supervise_two(scripts, tmp_path, soft=3.0, force=4.0, limit=5.0):
    start = time.monotonic()
    outputs = {name: (tmp_path / f"{name}.log").open("w", buffering=1) for name in scripts}
    with (tmp_path / "notes.log").open("w", buffering=1) as notes:
        codes, cancelled, failed = runner.supervise_all(
            {name: [sys.executable, "-c", script] for name, script in scripts.items()},
            envs={name: os.environ.copy() for name in scripts},
            outputs=outputs,
            notes=notes,
            started=start,
            soft=soft,
            force=force,
            limit=limit,
        )
    for out in outputs.values():
        out.close()
    return codes, cancelled, failed, time.monotonic() - start, (tmp_path / "notes.log").read_text()


SLEEP = "import time; time.sleep(30)"


def test_a_failing_phase_stops_the_other_before_the_budget(tmp_path):
    codes, cancelled, failed, elapsed, notes = supervise_two(
        {"remote": "import time; time.sleep(0.2); raise SystemExit(3)", "local": SLEEP}, tmp_path
    )
    assert failed == "remote" and not cancelled
    assert codes["remote"] == 3 and codes["local"] != 0
    assert elapsed < 2
    assert "phase remote failed (exit 3); stopping the others" in notes


def test_a_peer_that_ignores_the_stop_is_killed_force_minus_soft_after_the_failure(tmp_path):
    stubborn = "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"
    codes, cancelled, failed, elapsed, notes = supervise_two(
        {"remote": stubborn, "local": "raise SystemExit(1)"},
        tmp_path,
        soft=3.0,
        force=3.5,
        limit=5.0,
    )
    assert failed == "local" and codes["local"] == 1 and codes["remote"] != 0
    assert 0.5 <= elapsed < 2.5
    assert "forced stop" in notes


def test_both_phases_share_one_deadline(tmp_path):
    codes, cancelled, failed, elapsed, notes = supervise_two(
        {"remote": SLEEP, "local": SLEEP}, tmp_path, soft=0.4, force=0.7, limit=1.0
    )
    assert cancelled and failed is None and codes == {"remote": 124, "local": 124}
    assert elapsed < 2


def test_both_phases_passing_is_green(tmp_path):
    codes, cancelled, failed, _, _ = supervise_two({"remote": "pass", "local": "pass"}, tmp_path)
    assert codes == {"remote": 0, "local": 0} and not cancelled and failed is None


def fake_run(tmp_path, monkeypatch, scripts):
    """run() end to end, with each phase's pytest replaced by a tiny script."""
    (tmp_path / ".venv/bin").mkdir(parents=True)
    (tmp_path / ".venv/bin/python").write_text("")
    monkeypatch.setattr(runner, "ROOT", tmp_path)
    monkeypatch.setattr(
        runner, "pytest_command", lambda python, phase: [sys.executable, "-c", scripts[phase]]
    )
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused")
    log = tmp_path / "out/md-suite.log"
    code = runner.run([str(log)], time.monotonic())
    return code, log.read_text()


def test_the_log_holds_both_phases_and_a_per_phase_exit_line(tmp_path, monkeypatch):
    code, text = fake_run(
        tmp_path,
        monkeypatch,
        {"remote": "print('remote says hi')", "local": "print('local says hi')"},
    )
    assert code == 0
    assert "mode=concurrent" in text and "workers=remote:-n4,local:-n6 peak=10" in text
    log = tmp_path / "out/md-suite.log"
    assert f"phase output while running: remote={log}.remote local={log}.local" in text
    assert text.index("phase remote output") < text.index("remote says hi")
    assert text.index("phase local output") < text.index("local says hi")
    assert "md-suite: phase remote: passed" in text and "md-suite: phase local: passed" in text
    exit_line = [line for line in text.splitlines() if line.startswith("md-suite: exit=")]
    assert len(exit_line) == 1
    for field in (
        "exit=0",
        "elapsed=",
        "pending_resources=0",
        "cancelled=False",
        "remote=0",
        "local=0",
        "stopped_by=none",
    ):
        assert field in exit_line[0]
    assert not list((tmp_path / "out").glob("md-suite.log.remote")), "phase logs are folded in"


def test_a_remote_failure_reports_the_local_phase_as_incomplete_not_passed(tmp_path, monkeypatch):
    code, text = fake_run(tmp_path, monkeypatch, {"remote": "raise SystemExit(1)", "local": SLEEP})
    assert code == 1
    assert "md-suite: phase remote: failed (exit 1)" in text
    assert "md-suite: phase local: stopped after phase remote failed" in text
    assert "incomplete, not a pass" in text
    assert "stopped_by=remote" in text
