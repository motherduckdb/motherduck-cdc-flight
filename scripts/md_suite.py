#!/usr/bin/env python3
"""Run the fixed MD budget and all local/PG tests, concurrently, with a ten-minute outer deadline.

Two phases run at once under one supervisor and one deadline:
- remote: the md_allowlist.json nodes on four workers, with the --md-suite contract (exactly
  the allowlist collected, all passing);
- local: every other test on six workers, with MotherDuck disabled (no token, no
  CDC_TEST_MD; the session refuses to start otherwise).
A failure in either phase stops the other, as -x would.
"""

import argparse
import json
import os
import signal
import subprocess
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIMIT = 600
SOFT_STOP = 540
FORCE_STOP = 590
WORKERS = {"remote": 4, "local": 6}
CHILD_GROUPS = []
# How long the supervisor waits to reap a child it has just SIGKILLed: a killed process dies at
# once unless it's in an uninterruptible wait, so this normally returns within milliseconds.
REAP = 1.0
# Removed from the local phase's environment (compared case-insensitively).
MOTHERDUCK_VARIABLES = {"motherduck_token", "cdc_test_md"}


def group_alive(pid):
    try:
        os.killpg(pid, 0)
        return True
    except ProcessLookupError:
        return False


def signal_group(pid, sig):
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass


def supervise(command, *, env, output, started, soft=SOFT_STOP, force=FORCE_STOP, limit=LIMIT):
    """One child: (exit code, cancelled). See supervise_all."""
    codes, cancelled, _ = supervise_all(
        {"run": command},
        envs={"run": env},
        outputs={"run": output},
        notes=output,
        started=started,
        soft=soft,
        force=force,
        limit=limit,
    )
    return codes["run"], cancelled


def supervise_all(
    commands, *, envs, outputs, notes, started, soft=SOFT_STOP, force=FORCE_STOP, limit=LIMIT
):
    """Run the commands concurrently, each in its own process group, until every group is gone.

    The controller lives outside the children's sessions, including stuck teardowns. At the
    soft stop, or on SIGINT/SIGTERM, every group gets SIGTERM (fixture cleanup still runs).
    When one child fails, the others get SIGTERM the same way. SIGKILL follows at the force
    stop, or force - soft seconds after an interrupt or a failure. Nothing outlives `limit`, but
    the reap of a child killed there (at most REAP seconds).

    Returns ({name: exit code}, cancelled, the name of the child that failed first or None).
    A cancelled child's code is 124, except the child that failed before the cancel.

    Durations are injectable only through this Python API for cheap subprocess tests;
    the public command exposes no way to extend the ten-minute limit.
    """
    children = {}
    for name, command in commands.items():
        children[name] = subprocess.Popen(
            command,
            cwd=ROOT,
            env=envs[name],
            stdout=outputs[name],
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        CHILD_GROUPS.append(children[name].pid)
    interrupted = []
    previous = {}

    def stop(signum, frame):
        interrupted.append(time.monotonic())

    def signal_all(sig):
        for child in children.values():
            if group_alive(child.pid):
                signal_group(child.pid, sig)

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.signal(sig, stop)
    cancelled = forced = False
    failed = stopping = None
    done = {}
    try:
        while True:
            elapsed = time.monotonic() - started
            now = time.monotonic()
            for name, child in children.items():
                status = child.poll()
                if status not in (None, 0) and failed is None and not cancelled:
                    failed, stopping = name, stopping or now
                    if len(children) > 1:
                        notes.write(
                            f"md-suite: phase {name} failed (exit {status}); stopping the others\n"
                        )
                        notes.flush()
                    signal_all(signal.SIGTERM)
                if status is not None and not group_alive(child.pid):
                    done[name] = status
            if len(done) == len(children):
                codes = {
                    name: (124 if cancelled and name != failed else status)
                    for name, status in done.items()
                }
                return codes, cancelled, failed
            if (elapsed >= soft or interrupted) and not cancelled:
                cancelled = True
                stopping = stopping or (interrupted[0] if interrupted else now)
                notes.write("md-suite: budget/interrupt stop; allowing fixture cleanup\n")
                notes.flush()
                signal_all(signal.SIGTERM)
            early_force = stopping is not None and now - stopping >= force - soft
            if (elapsed >= force or early_force) and not forced:
                forced = True
                signal_all(signal.SIGKILL)
                notes.write("md-suite: forced stop; reconcile the resource registry\n")
                notes.flush()
            if elapsed >= limit:
                signal_all(signal.SIGKILL)
                # No unbounded wait for a remote query, teardown or process group.
                return {name: 124 for name in children}, True, failed
            time.sleep(min(0.1, max(0, limit - elapsed)))
    finally:
        for child in children.values():
            CHILD_GROUPS.remove(child.pid)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        for child in children.values():
            if child.poll() is None:
                signal_group(child.pid, signal.SIGKILL)
                # Reap the killed leader, also past the limit: an unreaped zombie keeps its
                # process group alive. Bounded by REAP; in the command the limit is also the
                # outer timer's, which exits 124 if it fires first.
                try:
                    child.wait(timeout=REAP)
                except subprocess.TimeoutExpired:
                    pass


def pending_resources(directory):
    latest = {}
    for path in directory.glob("*.jsonl"):
        for index, line in enumerate(path.read_text().splitlines()):
            try:
                row = json.loads(line)
                latest[row["kind"], row["name"]] = row["event"]
            except (ValueError, KeyError):
                # A killed writer may leave a partial final record. Fail closed;
                # never interpret malformed ownership data as complete cleanup.
                latest["incomplete_journal", f"{path.name}:{index}"] = "allocated"
    return [
        {"kind": kind, "name": name}
        for (kind, name), state in latest.items()
        if state != "released"
    ]


def allowlist_ids():
    return [row["nodeid"] for row in json.loads((ROOT / "tests/md_allowlist.json").read_text())]


def pytest_command(python, phase):
    """The remote phase names the allowlist's node ids, so it collects only those files."""
    command = [
        str(python),
        "-m",
        "pytest",
        "-q",
        "-n",
        str(WORKERS[phase]),
        "--maxschedchunk=1",
        f"--md-suite-phase={phase}",
        "-x",
        "--max-worker-restart=0",
        "-k",
        "not benchmark",
        "-p",
        "no:cacheprovider",
        "--durations=0",
        "--durations-min=0.5",
    ]
    if phase == "remote":
        return command + ["--md-suite", *allowlist_ids()]
    return command + ["-rs"]  # skip reasons, so a run-to-skip change is visible


def phase_env(base, phase):
    if phase == "remote":
        return {**base, "CDC_TEST_MD": "1"}
    return {k: v for k, v in base.items() if k.lower() not in MOTHERDUCK_VARIABLES}


def phase_summary(phase, code, cancelled, failed):
    if code == 0:
        return f"md-suite: phase {phase}: passed"
    if failed == phase:
        return f"md-suite: phase {phase}: failed (exit {code})"
    if failed:
        return f"md-suite: phase {phase}: stopped after phase {failed} failed (exit {code}); incomplete, not a pass"
    if cancelled:
        return f"md-suite: phase {phase}: cancelled at the budget/interrupt stop (exit {code})"
    return f"md-suite: phase {phase}: failed (exit {code})"


def main(argv=None):
    started = time.monotonic()

    def expired(signum, frame):
        for group in CHILD_GROUPS:
            signal_group(group, signal.SIGKILL)
        os._exit(124)

    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, LIMIT)
    try:
        return run(argv, started)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def run(argv, started):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--lock-slot", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--run-registry", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    python = ROOT / ".venv/bin/python"
    if not python.exists() or not os.getenv("CDC_TEST_PG_DSN"):
        parser.error("run uv sync --dev beforehand and set CDC_TEST_PG_DSN")
    args.log = args.log.resolve()
    args.log.parent.mkdir(parents=True, exist_ok=True)
    resources = Path(str(args.log) + ".resources-" + uuid.uuid4().hex[:8])
    resources.mkdir()
    events = resources / "events"
    events.mkdir()
    slot = args.lock_slot
    # The wrapper queues before exec; its PID becomes ours and its slot stays held.
    if slot and (slot / "pid").read_text().strip() != str(os.getpid()):
        parser.error("the admission slot belongs to another process")
    if args.run_registry:
        with args.run_registry.open("a") as out:
            out.write(f"{time.time():.0f} {os.getpid()} {ROOT} {args.log}\n")
    shared = {
        **os.environ,
        "MD_SUITE_RESOURCE_DIR": str(resources),
        "MD_SUITE_RESULTS": str(args.log) + ".results",
        "MD_SUITE_STARTED": str(started),
        "MD_SUITE_EVENTS_DIR": str(events),
    }
    Path(shared["MD_SUITE_RESULTS"]).write_text("")
    phases = list(WORKERS)
    commands = {phase: pytest_command(python, phase) for phase in phases}
    envs = {phase: phase_env(shared, phase) for phase in phases}
    phase_logs = {phase: Path(f"{args.log}.{phase}") for phase in phases}

    try:
        with args.log.open("w", buffering=1) as output:
            admitted = time.time() - (time.monotonic() - started)
            stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(admitted))
            deadline = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(admitted + LIMIT))
            workers = ",".join(f"{phase}:-n{WORKERS[phase]}" for phase in phases)
            output.write(
                f"md-suite: mode=concurrent start={stamp} cwd={ROOT} workers={workers} peak={sum(WORKERS.values())} slot={slot.name if slot else 'direct'} cap=600s deadline={deadline}\n"
            )
            output.write(f"md-suite: resource registry={resources}\n")
            # Appended below when both phases end; after a forced exit (the outer watchdog),
            # they stay where they are.
            output.write(
                "md-suite: phase output while running: "
                + " ".join(f"{phase}={phase_logs[phase]}" for phase in phases)
                + "\n"
            )
            files = {phase: phase_logs[phase].open("w", buffering=1) for phase in phases}
            try:
                codes, cancelled, failed = supervise_all(
                    commands, envs=envs, outputs=files, notes=output, started=started
                )
            finally:
                for out in files.values():
                    out.close()
            # Each phase's pytest output follows, whole, so the log stays the one record.
            for phase in phases:
                output.write(f"md-suite: ---- phase {phase} output ----\n")
                output.write(phase_logs[phase].read_text())
                phase_logs[phase].unlink()
            output.write("md-suite: ---- end of phase output ----\n")
            for phase in phases:
                output.write(phase_summary(phase, codes[phase], cancelled, failed) + "\n")
            if failed:
                code, stopped_by = codes[failed], failed
            elif cancelled:
                code, stopped_by = 124, "deadline"
            else:
                code = next((c for c in codes.values() if c), 0)
                stopped_by = "none"
            pending = pending_resources(resources)
            if pending and code == 0:
                code = 1
            per_phase = " ".join(f"{phase}={codes[phase]}" for phase in phases)
            output.write(
                f"md-suite: exit={code} elapsed={time.monotonic() - started:.2f}s pending_resources={len(pending)} cancelled={cancelled} {per_phase} stopped_by={stopped_by}\n"
            )
            if pending:
                output.write("md-suite: cleanup incomplete; owner-scoped reconciliation required\n")
        print(f"md-suite: exit={code}; log={args.log}; resource registry={resources}")
        return code
    finally:
        if slot:
            for name in ("owner", "pid"):
                (slot / name).unlink(missing_ok=True)
            slot.rmdir()


if __name__ == "__main__":
    raise SystemExit(main())
