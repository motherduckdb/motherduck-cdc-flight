"""The fixed remote regression budget. No environment flag restores a larger matrix."""

import json
import os
import re
import signal
import time
from functools import lru_cache
from pathlib import Path

import duckdb
import md_resources
import pytest

POLICY = Path(__file__).with_name("md_allowlist.json")
# The approved remote budget: md_allowlist.json holds exactly this many. 32 since the Setup
# Flight's binding node (test_md_bindings): every MD_* statement its path sends must bind in
# MotherDuck, which the setup tests' fake connection can't check. 36 since four BC-era nodes
# (test_bc_era): the mirror's BC values depend on how the server casts a negative year. 37
# since the type widening node (test_type_widening): its ALTER, MERGE and checkpoint must
# commit, or roll back, as one MotherDuck transaction. 41 since the backfill queue's two claim
# nodes (test_backfill_queue_md: its slot limit and claim tokens rest on MotherDuck's conflicts)
# and the claim guard's two (test_claim_guard: the fence rules behind them, against a second
# client). 42 since the lease fence's node (test_lease_fence: take against guarded write for
# each worker lease, which rests on MotherDuck's conflicts). 44 since the source upgrade's two
# nodes (test_upgrade_md: a lost process, and a second one arriving).
BUDGET = 44
PASSED = set()
# Functions whose [motherduck] variant pytest_generate_tests left out; the remote cases any
# plugin deselected (the budget here, -k, -m, --deselect); the remote cases in the final
# selection (on a worker, sent to the controller in workeroutput); and the remote cases that
# passed (counted where the reports arrive: the controller under xdist).
UNGENERATED = pytest.StashKey[set]()
DESELECTED = pytest.StashKey[set]()
BUDGET_REMOVED = pytest.StashKey[set]()
COLLECTED = pytest.StashKey[int]()
REMOTE_PASSED = pytest.StashKey[int]()
# An xdist worker's refusal of a selection that drops [motherduck] variants (dropped()).
REFUSED = pytest.StashKey[str]()
CONFIG = None
ORIGINAL_CONNECT = None


def suite_phase(config):
    """md_suite.py's phase for this session: "remote" (the 41 allowlisted nodes), "local"
    (everything else, MotherDuck disabled), or None for an ordinary run."""
    return config.getoption("md_suite_phase", default=None)


def local_phase():
    return CONFIG is not None and suite_phase(CONFIG) == "local"


def timing_event(phase, config, **fields):
    directory = os.getenv("MD_SUITE_EVENTS_DIR")
    if not directory or not (config.getoption("md_suite", default=False) or suite_phase(config)):
        return
    start = float(os.environ["MD_SUITE_STARTED"])
    role = getattr(config, "workerinput", {}).get("workerid", "controller")
    # "phase" is the event's name (an older field); "suite_phase" is md_suite.py's phase,
    # since the two phases' xdist workers reuse the same gw ids.
    row = {
        "phase": phase,
        "suite_phase": suite_phase(config) or "all",
        "role": role,
        "elapsed": round(time.monotonic() - start, 3),
        **fields,
    }
    with (Path(directory) / f"{os.getpid()}.jsonl").open("a") as out:
        out.write(json.dumps(row) + "\n")


def result_line(text):
    path = os.getenv("MD_SUITE_RESULTS")
    if path and CONFIG is not None and not hasattr(CONFIG, "workerinput"):
        with open(path, "a") as out:
            out.write(text + "\n")


def failure_reason(report):
    crash = getattr(report.longrepr, "reprcrash", None)
    text = crash.message if crash is not None else str(report.longrepr or "")
    return " ".join(text.split())[:300]


def configure(config):
    global CONFIG, ORIGINAL_CONNECT
    CONFIG = config
    PASSED.clear()
    config._md_busy_seconds = 0.0
    config._md_remote_seconds = 0.0
    result_line("# md-suite results: FAILED/ERROR ids as they happened (short-summary format)")
    phase = suite_phase(config)
    result_line(
        f"# start {time.strftime('%Y-%m-%d %H:%M:%S')} pid {os.getpid()}"
        + (f" phase {phase}" if phase else "")
    )
    timing_event("configure", config)
    if not (config.getoption("md_suite", default=False) or phase == "local"):
        return
    ORIGINAL_CONNECT = duckdb.connect

    def checked(database=":memory:", *args, **kwargs):
        if str(database).startswith("md:"):
            if phase == "local":
                raise AssertionError("MotherDuck connection in md-suite's local phase")
            if not (md_resources.ACTIVE_REMOTE or md_resources.CLEANING):
                raise AssertionError("unbudgeted MotherDuck connection outside an allowlisted case")
        return ORIGINAL_CONNECT(database, *args, **kwargs)

    duckdb.connect = checked


def unconfigure(config):
    global CONFIG, ORIGINAL_CONNECT
    if ORIGINAL_CONNECT is not None:
        duckdb.connect = ORIGINAL_CONNECT
        ORIGINAL_CONNECT = None
    CONFIG = None


@lru_cache
def allowlist():
    rows = json.loads(POLICY.read_text())
    nodes = {row["nodeid"]: row for row in rows}
    if len(rows) != BUDGET or len(nodes) != BUDGET or any(not r.get("reason") for r in rows):
        raise pytest.UsageError(
            f"md_allowlist.json must contain exactly {BUDGET} unique, justified nodes"
        )
    return nodes


def md_ordinary(config):
    """An ordinary run with CDC_TEST_MD=1 (not md_suite.py's): its selection must not drop a
    [motherduck] variant unnoticed, unless --md-local-only says the run is local on purpose."""
    return (
        os.getenv("CDC_TEST_MD") == "1"
        and not config.getoption("md_suite", default=False)
        and suite_phase(config) is None
        and not config.getoption("md_local_only", default=False)
    )


def explicit_node(config):
    """Only a single fully named diagnostic may add a non-allowlisted remote case."""
    named = [a for a in config.args if "::" in a]
    if len(named) != 1:
        return None
    path, _, name = named[0].partition("::")
    try:
        path = (config.invocation_params.dir / path).resolve().relative_to(config.rootpath)
    except ValueError:
        return None
    return f"{path.as_posix()}::{name}"


def pytest_addoption(parser):
    parser.addoption(
        "--md-suite", action="store_true", help=f"require the complete {BUDGET}-case MD budget"
    )
    parser.addoption(
        "--md-suite-phase",
        choices=("remote", "local"),
        default=None,
        help="md_suite.py's phase: remote runs only the allowlist (with --md-suite); "
        "local runs everything else with MotherDuck disabled",
    )
    parser.addoption(
        "--md-local-only",
        action="store_true",
        help="with CDC_TEST_MD=1, accept a selection that leaves out [motherduck] variants",
    )


@pytest.hookimpl(tryfirst=True)
def pytest_generate_tests(metafunc):
    if "stores" not in metafunc.fixturenames:
        return
    # Explicit local parametrizations and the two mixed secondary-axis tables own
    # their own cases. All new ordinary stores tests otherwise default to local.
    for mark in metafunc.definition.iter_markers("parametrize"):
        names = mark.args[0]
        names = names.split(",") if isinstance(names, str) else names
        if "stores" in [n.strip() for n in names]:
            return
    function = metafunc.definition.nodeid
    selected = any(n.startswith(function + "[") for n in allowlist())
    diagnostic = explicit_node(metafunc.config)
    diagnostic = (diagnostic or "").startswith(function + "[motherduck")
    params = ["local", "motherduck"] if selected or diagnostic else ["local"]
    if params == ["local"]:
        # Its [motherduck] variant, never generated: dropped if its local one is selected.
        metafunc.config.stash.setdefault(UNGENERATED, set()).add(function)
    metafunc.parametrize("stores", params, indirect=True)


def remote(item):
    spec = getattr(item, "callspec", None)
    return (spec is not None and spec.params.get("stores") == "motherduck") or (
        item.get_closest_marker("motherduck") is not None
    )


def pytest_collection_modifyitems(config, items):
    allowed, diagnostic = allowlist(), explicit_node(config)
    removed = []
    for item in list(items):
        if remote(item) and item.nodeid not in allowed and item.nodeid != diagnostic:
            items.remove(item)
            removed.append(item)
    config.stash[BUDGET_REMOVED] = {i.nodeid for i in removed}
    if suite_phase(config) == "local":
        # The allowlisted remote cases run in the remote phase. Here they're deselected,
        # not skipped, so the two phases partition the collection.
        for item in list(items):
            if remote(item):
                items.remove(item)
                removed.append(item)
    if removed:
        config.hook.pytest_deselected(items=removed)
    # Ordinary local cases and complete-table variants retain their relative order.
    # Start the longest remote cases first so a large case cannot strand one worker.
    items.sort(key=lambda i: -allowed.get(i.nodeid, {}).get("observed_seconds", 0))


def pytest_deselected(items):
    """Every remote case deselected, by the budget here or by -k, -m or --deselect."""
    if CONFIG is not None:
        CONFIG.stash.setdefault(DESELECTED, set()).update(i.nodeid for i in items if remote(i))


def dropped(config, items):
    """CDC_TEST_MD=1 outside md_suite: a selection (a whole file, a class, several nodes, -k,
    --deselect) that leaves out [motherduck] cases (the budget's, or a function's whose local
    variant still runs) would pass on local cases alone, so it fails, listing them. Read from the final selection, after
    every plugin's deselection. A single named [motherduck] node is the diagnostic, and runs.
    Returns the refusal, or None."""
    selected = {i.nodeid for i in items}
    functions = {i.nodeid.partition("[")[0] for i in items}
    # The budget's removals were in the run's own selection; another plugin's (-k, -m,
    # --deselect) count where the function's local variant still runs.
    out = sorted(
        set(config.stash.get(BUDGET_REMOVED, ()))
        | {n for n in config.stash.get(DESELECTED, ()) if n.partition("[")[0] in functions}
    )
    out += sorted(
        f"{f}[motherduck...]" for f in config.stash.get(UNGENERATED, ()) if f in functions
    )
    out = [n for n in out if n not in selected]
    if not out:
        return None
    shown = "\n  ".join(out[:50]) + (f"\n  ... and {len(out) - 50} more" if len(out) > 50 else "")
    return (
        f"CDC_TEST_MD=1 but this selection leaves out {len(out)} [motherduck] case(s), so "
        f"it would run only their local variants:\n  {shown}\nName one [motherduck] node "
        "to run it, use scripts/md_suite.py for the budget, or pass --md-local-only."
    )


@pytest.hookimpl(optionalhook=True)
def pytest_testnodedown(node, error):
    """xdist: each worker collects the same items; the controller keeps its count."""
    output = getattr(node, "workeroutput", {})
    if CONFIG is None:
        return
    if output.get("md_collected") is not None:
        CONFIG.stash[COLLECTED] = max(CONFIG.stash.get(COLLECTED, 0), output["md_collected"])
    if output.get("md_dropped"):
        CONFIG.stash[REFUSED] = output["md_dropped"]


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    """With CDC_TEST_MD=1, the line an evidence comment quotes: the remote cases in the final
    selection, and how many of them passed."""
    if os.getenv("CDC_TEST_MD") != "1":
        return
    collected, passed = config.stash.get(COLLECTED, 0), config.stash.get(REMOTE_PASSED, 0)
    terminalreporter.write_line(f"motherduck cases: {collected} collected, {passed} passed")


REMOTE_ID = re.compile(r"\[(.*-)?motherduck(-.*)?\]$")


def remote_report(report):
    """A report's case is remote, as remote() says of its item: a `motherduck` parameter id
    in its node id, or the motherduck marker (a keyword, which xdist sends with the report)."""
    return bool(REMOTE_ID.search(report.nodeid)) or "motherduck" in report.keywords


@pytest.hookimpl(tryfirst=True)
def pytest_collection_finish(session):
    config = session.config
    timing_event("collection_finish", config, items=len(session.items))
    # The final selection, after -k, -m and --deselect: the refusal and the count read it.
    refused = dropped(config, session.items) if md_ordinary(config) else None
    if refused and not hasattr(config, "workeroutput"):
        raise pytest.UsageError(refused)
    if refused:  # an xdist worker: run nothing; the controller fails the session with it
        session.items.clear()
        config.workeroutput["md_dropped"] = refused
    config.stash[COLLECTED] = sum(1 for i in session.items if remote(i))
    if hasattr(config, "workeroutput"):
        config.workeroutput["md_collected"] = config.stash[COLLECTED]
    phase = suite_phase(session.config)
    if phase == "local" and any(remote(i) for i in session.items):
        raise pytest.UsageError("md-suite's local phase collected a remote case")
    if phase == "remote":
        if not session.config.getoption("md_suite"):
            raise pytest.UsageError("--md-suite-phase=remote requires --md-suite")
        local = [i.nodeid for i in session.items if not remote(i)]
        if local:
            raise pytest.UsageError(f"md-suite's remote phase collected local cases: {local[:5]}")
    if not session.config.getoption("md_suite"):
        return
    if os.getenv("CDC_TEST_MD") != "1" or not os.getenv("CDC_TEST_PG_DSN"):
        raise pytest.UsageError("md-suite requires CDC_TEST_MD=1 and CDC_TEST_PG_DSN")
    # Under xdist every worker collects. The controller does not own collected items.
    if not session.items and not hasattr(session.config, "workerinput"):
        return
    actual = {i.nodeid for i in session.items if remote(i)}
    if actual != set(allowlist()):
        raise pytest.UsageError(
            f"md-suite remote collection differs: missing={set(allowlist()) - actual}, extra={actual - set(allowlist())}"
        )


def pytest_runtest_logreport(report):
    if CONFIG is not None:
        CONFIG._md_busy_seconds += report.duration
        if report.nodeid in allowlist():
            CONFIG._md_remote_seconds += report.duration
            timing_event(
                "remote_report",
                CONFIG,
                nodeid=report.nodeid,
                stage=report.when,
                duration=round(report.duration, 4),
                outcome=report.outcome,
            )
    if report.when == "call" and report.passed and report.nodeid in allowlist():
        PASSED.add(report.nodeid)
    if CONFIG is not None and report.when == "call" and report.passed and remote_report(report):
        CONFIG.stash[REMOTE_PASSED] = CONFIG.stash.get(REMOTE_PASSED, 0) + 1
    if report.failed:
        status = "FAILED" if report.when == "call" else "ERROR"
        result_line(f"{status} {report.nodeid} - {failure_reason(report)}")


def pytest_collectreport(report):
    if report.failed:
        result_line(f"ERROR {report.nodeid or '(collection)'} - {failure_reason(report)}")


def pytest_sessionfinish(session, exitstatus):
    refused = session.config.stash.get(REFUSED, None)
    if refused and not hasattr(session.config, "workerinput"):
        session.exitstatus = pytest.ExitCode.USAGE_ERROR
        reporter = session.config.pluginmanager.get_plugin("terminalreporter")
        if reporter:
            reporter.write_line(f"ERROR: {refused}")
    if session.config.getoption("md_suite") and not hasattr(session.config, "workerinput"):
        missing = set(allowlist()) - PASSED
        if missing and exitstatus == 0:
            session.exitstatus = 1
            reporter = session.config.pluginmanager.get_plugin("terminalreporter")
            if reporter:
                reporter.write_line(
                    f"md-suite FAILED: mandatory remote cases did not pass: {sorted(missing)}"
                )

    phase = suite_phase(session.config)
    result_line(
        f"# end {time.strftime('%Y-%m-%d %H:%M:%S')} exitstatus {int(session.exitstatus)}"
        + (f" phase {phase}" if phase else "")
    )
    timing_event(
        "session_finish",
        session.config,
        remote_passed=len(PASSED),
        busy_seconds=round(getattr(session.config, "_md_busy_seconds", 0), 3),
        remote_seconds=round(getattr(session.config, "_md_remote_seconds", 0), 3),
        exitstatus=int(session.exitstatus),
    )


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_protocol(item, nextitem):
    if not item.config.getoption("md_suite") or not remote(item):
        md_resources.ACTIVE_REMOTE = False
        return (yield)
    # A timed-out worker cannot restart/retry a remote test: the runner disables
    # xdist worker restarts and stops on the first failure. Its journal survives.
    md_resources.ACTIVE_REMOTE = True
    old = signal.signal(signal.SIGALRM, lambda *args: os._exit(124))
    previous = signal.setitimer(signal.ITIMER_REAL, 150)
    try:
        return (yield)
    finally:
        signal.setitimer(signal.ITIMER_REAL, *previous)
        signal.signal(signal.SIGALRM, old)
        md_resources.ACTIVE_REMOTE = False
