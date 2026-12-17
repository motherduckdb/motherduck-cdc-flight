"""PostgreSQL 18's idle_replication_slot_timeout: a replication slot left idle longer than it is
invalidated at the next checkpoint (wal_status lost, invalidation_reason idle_timeout).

The capture slot is idle between ingest runs (it's active only while a run reads it), so its idle
time is at most the ingest schedule's longest gap. A nonzero timeout no longer than that gap, plus
a minute of scheduler jitter, loses the slot between normal runs: preflight refuses it, and
setup's check fails it. A timeout up to five times the interval (ingest_absent's page threshold)
would lose the slot after a few missed runs, before the page: a warning. 0 is off. Absent before
PostgreSQL 18.

The owner texts are the approved ones, verbatim."""

from cdc_flight.sources.postgres.connect import query

# The ingest schedule's longest gap when it isn't known (no registry row yet, as at setup's check
# and in `cdc preflight`; a schedule of none, or a cron that can't be parsed): the default */3.
DEFAULT_INTERVAL_S = 180
JITTER_S = 60
WARN_FACTOR = 5

# S14: the warning, for a value above the gap.
WARNING = (
    "idle_replication_slot_timeout is {value}: a replication slot left idle that long is "
    "invalidated at the next checkpoint. The slot is idle between ingest runs too, so a gap "
    "between runs or an ingest outage longer than {value} loses the slot. Set it to 0 (off), or "
    "above the outage you want to survive."
)
# S14b: the refusal, for a value no longer than the gap.
REFUSAL = (
    "idle_replication_slot_timeout is {value}, no longer than the gap between ingest runs "
    "(about {gap}), so the slot would be invalidated between runs. Set it to 0 (off), or well "
    "above {gap} (above the outage you want to survive)."
)

READ = (
    "SELECT setting::bigint,current_setting(name) FROM pg_settings "
    "WHERE name='idle_replication_slot_timeout'"
)


def show_form(seconds):
    """`seconds` as SHOW prints a time setting in seconds: the largest unit that divides it."""
    for unit, size in (("d", 86400), ("h", 3600), ("min", 60)):
        if seconds and seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def read(con):
    """(seconds, the value as SHOW prints it), or None before PostgreSQL 18 (no such setting).
    The comparison uses pg_settings.setting (seconds), never a parse of SHOW's form."""
    rows = query(con, READ)
    if not rows:
        return None
    return int(rows[0][0]), rows[0][1]


def assess(seconds, value, interval_s=None):
    """("refuse", S14b) at or below the gap, ("warn", S14) up to WARN_FACTOR × the interval,
    else None. `interval_s`: the ingest schedule's longest gap (None: DEFAULT_INTERVAL_S)."""
    if not seconds:
        return None
    interval = interval_s or DEFAULT_INTERVAL_S
    gap = interval + JITTER_S  # the longest a slot waits between runs, the jitter included
    if seconds <= gap:
        return "refuse", REFUSAL.format(value=value, gap=show_form(gap))
    if seconds <= WARN_FACTOR * interval:
        return "warn", WARNING.format(value=value)
    return None


def check(con, interval_s=None):
    """read() then assess(): (verdict, text, value) or None. `interval_s` may be a function,
    called only when PostgreSQL 18's timeout is set (so other runs read nothing more)."""
    found = read(con)
    if found is None or not found[0]:
        return None
    if callable(interval_s):
        interval_s = interval_s()
    verdict = assess(found[0], found[1], interval_s)
    return None if verdict is None else (*verdict, found[1])
