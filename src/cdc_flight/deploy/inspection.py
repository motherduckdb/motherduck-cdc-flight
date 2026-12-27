"""What a read-only inspection says about one installed component.

Every read either answers or is "unknown": a failed or refused read is never reported as
absent, and never as healthy. Nothing here writes, starts a Flight, registers or bootstraps.
The results hold ids, releases, schedules and secret names, never a value from a deploy file,
a secret or an owner's address."""

import dataclasses

PRESENT, ABSENT, UNKNOWN = "present", "absent", "unknown"

# A Problem's state, and what a "problem" or "unchecked" one asks of the owner.
PROBLEM, UNCHECKED, NOTE, OK = "problem", "unchecked", "note", "ok"
RETRY, APPROVAL, VERIFICATION, INCOMPATIBLE, DECISION = (
    "retry",
    "approval",
    "verification",
    "incompatible",
    "decision",
)
READ_AGAIN = "run this command again; if it fails again, check what this token can read"


@dataclasses.dataclass(frozen=True)
class Problem:
    """One line of a report about a component. The summary names components by what they
    are, never a Flight id or name, a route, or a value of a file or secret."""

    code: str
    state: str  # PROBLEM, UNCHECKED, NOTE or OK
    summary: str
    next_step: str | None = None
    kind: str | None = None  # None only for NOTE and OK


@dataclasses.dataclass(frozen=True)
class Component:
    kind: str  # "setup" or "notifier"
    state: str  # PRESENT, ABSENT or UNKNOWN
    flight_id: str | None = None
    owned: bool | None = None  # whether this user owns the Flight; None: not known
    facts: dict = dataclasses.field(default_factory=dict)
    # The sources that depend on it, sorted; None when that can't be read.
    dependents: tuple | None = None
    problems: tuple = ()


class Problems(list):
    """The inspection's sanitized findings: a failed read names what and its error type."""

    failed_reads = 0

    def read(self, what, call):
        """call()'s value, or None with the failure recorded."""
        try:
            return call()
        except (Exception, SystemExit) as exc:  # MD refuses a partial listing with SystemExit
            self.failed_reads += 1
            self.append(f"can't read {what} ({type(exc).__name__})")
            return None


@dataclasses.dataclass(frozen=True)
class Found:
    state: str
    flight_id: str | None = None
    owned: bool | None = None
    name: str | None = None
    # Whether cdc_ops.flights records this Flight; None when not found or unreadable.
    registered: bool | None = None
    duplicates: bool = False


def find_flight(md, name, registered, problems):
    """The component's Flight: the registered id when it names one, else the Flight called
    `name`. `registered`: cdc_ops.flights' id, "" for no row, None when unreadable."""
    mine = problems.read("your Flights", lambda: md.flights(owner_only=True))
    every = problems.read("the organization's Flights", lambda: md.flights(owner_only=False))
    if mine is None or every is None:
        return Found(UNKNOWN, registered or None)
    owned = {f["flight_id"] for f in mine}
    visible = {f["flight_id"]: f["flight_name"] for f in [*mine, *every]}
    if registered:
        if registered in visible:
            return Found(PRESENT, registered, registered in owned, visible[registered], True)
        problems.append("the registry names a Flight that doesn't exist or isn't visible")
    named = sorted(
        {f["flight_id"] for f in [*mine, *every] if f["flight_name"] == name},
        key=lambda i: (i not in owned, i),
    )
    if len(named) > 1:
        problems.append(f"more than one Flight is named {name}")
        return Found(UNKNOWN, duplicates=True)
    if named:
        problems.append(
            f"the Flight {name} was found by its name only"
            if registered is None
            else f"the Flight {name} isn't the one cdc_ops.flights records"
        )
        recorded = None if registered is None else False
        return Found(PRESENT, named[0], named[0] in owned, name, recorded)
    # A registry row we couldn't read, or one naming a Flight we can't see, might be
    # somebody's under another name: not absent.
    return Found(ABSENT if registered == "" else UNKNOWN, registered or None)
