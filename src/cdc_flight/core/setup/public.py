"""What the Setup Flight may say in public: the only path from a setup run to `cdc_ops` (its audit
row and the `cdc_ops.setup` row), which the operations Dive's viewers read.

The full result (the answers, the host, database and role, the script, the checklist text, the
client address) goes only to the owner-only `cdc_deploy.setup_runs` and the run's own log. Here
every value is rebuilt from a closed vocabulary or a checked shape, never copied through: an
unknown key is dropped, and a value of the wrong shape refuses (PublicValueError), so a new field
can't reach cdc_ops by accident.
"""

import re

STOPS = ("s0_answers", "a_server", "b_database", "c_approval", "c_running", "done", "failed")
STATES = ("waiting", "running", "ok", "failed")
ACTORS = ("owner", "admin", "dba")
CODES = (
    "draft_ok",
    "discard_ok",
    "ca_unknown",
    "answers_refused",
    "reach_ok",
    "reach_tcp_failed",
    "reach_no_tls",
    "reach_untrusted",
    "reach_name_mismatch",
    "secret_missing",
    "check_ok",
    "check_failed",
    # check sent a read replica's setup back to the answers: the host answered is a primary, or not
    # one instance's own endpoint (the Dive says which from the check items).
    "check_wrong_host",
    "slot_leftover",
    "check_waiting",
    "back_to_a",
    "plan_ready",
    "start_ok",
    "start_failed_deploy",
    "start_failed_preflight",
    # start stopped because a read replica's slot still waited for the primary (T9).
    "start_failed_waiting_for_primary",
    # ... or because start's own time cut that wait short.
    "start_failed_slot_wait_short",
    "start_failed_ingest",
    "start_failed_backfill",
    # status: a backfill start triggered hasn't started 30 minutes after start finished.
    "backfill_unconfirmed",
)
STATUSES = ("done", "already", "would", "refused", "busy", "waiting", "failed")
ACTIONS = ("bootstrap", "draft", "reach", "check", "status", "discard", "start")
# The setup checklist's item ids (sources/postgres/setup.py): failing_items and back_to=A.
# `version` and `feedback` are a read replica's (check sends them back to stop A); `pg_cron` is
# the primary's, on a read replica's checklist.
CHECKLIST_IDS = (
    "wal_level", "ipv4", "wal_cap", "slots", "senders", "restart", "network", "pg_cron",
    "version", "feedback",
    # Not a checklist item: PostgreSQL 18's idle_replication_slot_timeout, which check fails with its
    # own text (read_actions.STOP_TEXTS) when it's no longer than the gap between ingest runs.
    "idle_timeout",
)  # fmt: skip
CA_LABELS = ("Amazon RDS", "Supabase")
PLAN_KINDS = ("flight", "slot", "schedule", "backfill", "rls", "check", "deploy_file", "dive")

_COUNT = re.compile(r"\d{1,6}/\d{1,6}")
# check[] values, by id: a setting or a count, never a name or an address.
CHECK_VALUES = {
    "version": re.compile(r"\d{1,3}"),
    "encoding": re.compile(r"[A-Z0-9_]{1,16}"),
    "wal_level": re.compile(r"minimal|replica|logical"),
    "wal_cap": re.compile(r"-1|\d{1,9}(kB|MB|GB|TB)?"),
    "slots": _COUNT,
    "senders": _COUNT,
    "slot_leftover": re.compile(r"exists"),
    "tables": _COUNT,
    "rehearsal": None,
    "egress": re.compile(r"match|unlisted"),
    # A read replica's (preflight's STANDBY_REPORT_ITEMS).
    "replica": None,
    "feedback": re.compile(r"on|off"),
    "endpoint": None,
    "upstream_slot": None,
    "heartbeat": re.compile(r"fresh|clock_skew|unknown|stale|missing"),
    # PostgreSQL 18's idle_replication_slot_timeout as SHOW prints it (only when set).
    "idle_timeout": re.compile(r"\d{1,10}(ms|s|min|h|d)?"),
}
IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")
SLUG = re.compile(r"[A-Za-z0-9_.-]{1,64}")
RELEASE = re.compile(r"\d{1,3}\.\d{1,3}\.\d{1,3}(rc\d{1,3})?")
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
HEX64 = re.compile(r"[0-9a-f]{64}")
# A table as schema.table, the form the Dive already shows.
TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_$]{0,62}\.[A-Za-z_][A-Za-z0-9_$]{0,62}")
# next_cli: generic commands only, never a host.
NEXT_CLI = re.compile(r"cdc-flight-deploy setup [a-z_]+( --source [a-z_][a-z0-9_]{0,62})?")


class PublicValueError(ValueError):
    """A value that may not reach cdc_ops. The message names the field, never the value."""


def _one_of(field, value, allowed):
    if value not in allowed:
        raise PublicValueError(f"{field} is not one of its allowed values")
    return value


def _shape(field, value, pattern, *, optional=True):
    if value is None and optional:
        return None
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise PublicValueError(f"{field} doesn't have its public shape")
    return value


def _bool(field, value):
    if not isinstance(value, bool):
        raise PublicValueError(f"{field} must be true or false")
    return value


def check_items(items):
    """[{id, ok, value}], each id known and each value of its id's shape."""
    out = []
    for item in items or ():
        ident = _one_of("check.id", item.get("id"), CHECK_VALUES)
        pattern = CHECK_VALUES[ident]
        value = item.get("value")
        if pattern is None and value is not None:
            raise PublicValueError(f"check {ident} carries no value")
        out.append(
            dict(
                id=ident,
                ok=_bool(f"check {ident}.ok", item.get("ok")),
                value=None if pattern is None else _shape(f"check {ident}", value, pattern),
            )
        )
    return out


def failing_items(ids):
    return [_one_of("failing_items", i, CHECKLIST_IDS) for i in ids or ()]


def reach(value):
    if value is None:
        return None
    return {k: _bool(f"reach.{k}", value.get(k)) for k in ("tcp", "tls", "name_match")}


def progress(value):
    """start's progress: whether the Flights are deployed (the Dive's model reads a bool; the
    roles stay in the full result), the slot, the ingest Flight, the backfills."""
    if value is None:
        return None
    return dict(
        flights=_bool("progress.flights", bool(value.get("flights"))),
        slot=_bool("progress.slot", bool(value.get("slot"))),
        ingest_on=_bool("progress.ingest_on", bool(value.get("ingest_on"))),
        backfills=[
            _shape("progress.backfills", t, TABLE, optional=False)
            for t in value.get("backfills") or ()
        ],  # fmt: skip
    )


BODY_FIELDS = (
    "stop",
    "state",
    "code",
    "at",
    "next_actor",
    "next_cli",
    "secret_name",
    "secret_present",
    "org_slug",
    "reach",
    "check",
    "failing_items",
    "release",
    "progress",
    "registered",
    "ca_label",
    "unconfirmed",
    "mode",
)
# The setup's mode, from its answers: the Dive picks a read replica's texts by it, never its
# actions. A body from before the field reads as a primary's.
MODES = ("primary", "replica")


def body(previous, update, *, at):
    """The next `cdc_ops.setup` body (v1): `previous` (a stored body, or None) with `update`'s
    fields, every one rebuilt here. `at` is the write's time, as text."""
    merged = dict(previous or {})
    merged.update({k: v for k, v in update.items() if k in BODY_FIELDS})
    return {
        "v": 1,
        "stop": _one_of("stop", merged.get("stop"), STOPS),
        "state": _one_of("state", merged.get("state"), STATES),
        "code": None if merged.get("code") is None else _one_of("code", merged["code"], CODES),
        "at": str(at),
        "next_actor": _one_of("next_actor", merged.get("next_actor"), ACTORS),
        "next_cli": _shape("next_cli", merged.get("next_cli"), NEXT_CLI),
        "secret_name": _shape("secret_name", merged.get("secret_name"), IDENTIFIER),
        "secret_present": bool(merged.get("secret_present")),
        "org_slug": _shape("org_slug", merged.get("org_slug"), SLUG),
        "reach": reach(merged.get("reach")),
        "check": check_items(merged.get("check")) if merged.get("check") is not None else None,
        "failing_items": failing_items(merged.get("failing_items")),
        "release": _shape("release", merged.get("release"), RELEASE),
        "progress": progress(merged.get("progress")),
        # Set by start once preflight registers the source; kept on done and failed.
        "registered": bool(merged.get("registered")),
        # status's fail-safe: start's backfills with no sign of starting (backfill_unconfirmed).
        "unconfirmed": [
            _shape("unconfirmed", t, TABLE, optional=False) for t in merged.get("unconfirmed") or ()
        ],
        "mode": _one_of("mode", merged.get("mode") or "primary", MODES),
        # The provider CA's name, for the reach_untrusted text: one of a closed set.
        "ca_label": (
            None
            if merged.get("ca_label") is None
            else _one_of("ca_label", merged["ca_label"], CA_LABELS)
        ),
    }


def plan_lines(lines):
    """start's dry run: each "<kind>: <text>" with a known kind. The text is built by
    start from public parts; here only the kind is checked."""
    out = []
    for line in lines or ():
        kind, sep, _ = str(line).partition(": ")
        if not sep:
            raise PublicValueError("plan_lines entries are '<kind>: <text>'")
        _one_of("plan_lines kind", kind, PLAN_KINDS)
        out.append(str(line))
    return out


def audit_inputs(action, source_id, supplied):
    """The audit row's `inputs`: the action, the source and the names of the keys supplied,
    never their values."""
    return dict(
        action=_one_of("action", action, ACTIONS),
        source_id=_shape("source_id", source_id, IDENTIFIER),
        fields=sorted(
            _shape("fields", k, re.compile(r"CDC_[A-Z0-9_]{1,40}"), optional=False)
            for k in supplied
        ),  # fmt: skip
    )


def audit_result(full, *, stop=None, state=None):
    """The audit row's `result`: status, action, stop, state, code, preview id, and on start's
    dry run its confirm digest and plan lines. Nothing else of the full result."""
    out = dict(
        status=_one_of("status", full.get("status"), STATUSES),
        action=_one_of("action", full.get("action"), ACTIONS),
        stop=None if stop is None else _one_of("stop", stop, STOPS),
        state=None if state is None else _one_of("state", state, STATES),
        code=None if full.get("code") is None else _one_of("code", full["code"], CODES),
        preview_id=_shape("preview_id", full.get("run_id"), UUID),
    )
    if full.get("action") == "start" and full.get("status") == "would":
        out["confirm"] = _shape("confirm", full.get("confirm"), HEX64)
        out["plan_lines"] = plan_lines(full.get("plan_lines"))
    return out
