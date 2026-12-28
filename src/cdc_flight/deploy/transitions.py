"""Which upgrades the installation upgrade carries out, what each one switches on, and the
runs of the old code it waits for (dev-docs/releases.md, "Upgrade transitions"). No command
calls it yet.

The target is always the tool's own release. A release PR edits ORIGINS, and GATES when it
raises the release level."""

import dataclasses

from cdc_flight.core.ops import releases

# The releases a source can be upgraded from; any other is refused. 0.5.3 is inspected only:
# upgrading from it stays the manual steps of its own notes.
ORIGINS = ("0.6.0", "0.6.1", "0.7.0")


@dataclasses.dataclass(frozen=True)
class Gate:
    """A behaviour a source switches on once every one of `commands` it has deployed records
    `level`."""

    level: int
    feature: str
    commands: tuple
    # Runs of these Flights' old code end before the upgrade's first write.
    before_first_write: tuple = ()


GATES = (
    Gate(
        releases.SCHEMA_FOLLOW, "following type widenings and table renames", releases.LOG_READERS
    ),
    Gate(releases.QUEUE, "the rebuild queue", ("backfill", "apply"), ("backfill",)),
    Gate(
        releases.FIRST_COPY_INTENT,
        "retrying a new table's first copy",
        ("apply", "table-action", "table-membership"),
    ),
)
# Runs of their old code end before a source's release records open a gate.
BEFORE_RELEASES = ("apply", "table-action", "table-membership")
TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED")
# How long an old run is waited for before the upgrade gives up, to be resumed later.
RUN_WAIT_S, POLL_S = 900, 15


class Unsupported(Exception):
    """No supported upgrade: the message says why, in our own words."""


class StillRunning(Exception):
    """Old runs outlived the wait. `runs`: [(flight_id, run_number)]; `name(flight_id)` says
    which Flight that is."""

    def __init__(self, runs, name="Flight {}".format):
        super().__init__(", ".join(f"run {number} of {name(flight)}" for flight, number in runs))
        self.runs = runs


def check(origin, target, own):
    """Refuse an upgrade this tool (release `own`) doesn't carry out."""
    if target != own:
        raise Unsupported(f"this tool upgrades to its own release, {own}, only")
    if origin != own and origin not in ORIGINS:
        shown = origin or "an unrecorded release"
        raise Unsupported(f"upgrading from {shown} to {own} isn't supported")


def crossed(before, after):
    """The gates an upgrade opens. `before` and `after`: {command: release level} for the
    commands the source has deployed; a command `before` lacks records nothing yet."""

    def open_at(levels, gate):
        have = [levels.get(command) or 0 for command in gate.commands if command in after]
        return bool(have) and min(have) >= gate.level

    return [gate for gate in GATES if open_at(after, gate) and not open_at(before, gate)]


def waited_for(gates):
    """(commands whose old runs end before the first write, and before the releases records)."""
    first = sorted({command for gate in gates for command in gate.before_first_write})
    # An old run can also start between the first write and its Flight's update.
    later = tuple(sorted({*BEFORE_RELEASES, *first})) if gates else ()
    return tuple(first), later


def old_runs(runs, flights):
    """[(flight_id, run_number)] of the runs not yet ended that run old code. `flights`:
    {flight_id: the first version with the new code, or None when the Flight has none yet};
    `runs(flight_id)` gives MD_LIST_FLIGHT_RUNS rows with run_number, status, flight_version.
    A status or version this code can't read counts as running and old."""
    found = []
    for flight, new in flights.items():
        for run in runs(flight):
            if str(run["status"]).removeprefix("RUN_STATUS_") in TERMINAL:
                continue
            version = run["flight_version"]
            if new is None or version is None or version < new:
                found.append((flight, run["run_number"]))
    return found


def wait_for_old_runs(runs, flights, *, clock, sleep, beat, say, name="Flight {}".format):
    """Wait until no run of the old code is left, renewing the claim with `beat()`; after
    RUN_WAIT_S raise StillRunning, with nothing written."""
    deadline, said = clock() + RUN_WAIT_S, None
    while left := old_runs(runs, flights):
        if clock() >= deadline:
            raise StillRunning(left, name)
        if left != said:
            say(f"waiting for {StillRunning(left, name)} to end (still running the old code)")
            said = left
        sleep(POLL_S)
        beat()
