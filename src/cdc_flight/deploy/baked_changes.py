"""What an update changes inside a Flight, named in the plan (docs/flights.md, "Deploy a source's
Flights"): the settings baked into its stub, its config keys and its Flights secrets. So a
setting change can't pass as a package upgrade (`update: source_code` alone).

- **Read, never run:** a stub's module-level `NAME = <literal>` assignments, each through
  ast.literal_eval. A source that doesn't parse, or isn't a cdc_flight stub, gives None, and
  the plan line stays as it was.
- **Names only, never connection values:** the plan can show where readers other than the
  owner see it, so the SSH tunnel's host, port, user and host key are named as changed, never
  shown; config and secrets by name only. A CA file is shown by its pin's first 8 hex.
- **Two changes are warnings**, approved with the plan (in its digest, like the deletes
  flip): run logs turned off (W1) and the SSH tunnel removed (W2). Everything else is a note,
  outside the digest.

Owner-facing texts: approved by the user on 2026-12-10.
"""

import ast

from cdc_flight.core.runtime.distribution import NAME as PACKAGE

STUB_MARK = "# cdc_flight Flight stub."
PREFIX = "this --apply changes: "
LOGS_OFF = (
    "this --apply turns off this Flight's run logs: its runs stop writing log lines to the "
    "table cdc_ops.run_logs"
)
SSH_OFF = (
    "this --apply removes this Flight's SSH tunnel: the Flight then connects to the source "
    "database directly"
)
STUB_ONLY = "the Flight's stub code changed, but no setting did"
SSH_FIELDS = (("host", "host"), ("port", "port"), ("user", "user"), ("host_key", "host key"))


def baked(source_code):
    """{name: value} of a stub's top-level literal assignments, or None when the source isn't a
    cdc_flight stub or doesn't parse. Nothing is executed."""
    if not isinstance(source_code, str) or not source_code.startswith(STUB_MARK):
        return None
    try:
        tree = ast.parse(source_code)
    except (SyntaxError, ValueError, MemoryError, RecursionError):
        # A source the parser can't hold (deep nesting): not a stub we can read, so the plan
        # line stays `update: source_code` rather than the plan failing.
        return None
    values = {}
    for node in tree.body:
        if not (isinstance(node, ast.Assign) and len(node.targets) == 1):
            continue
        target = node.targets[0]
        if not isinstance(target, ast.Name):
            continue
        try:
            values[target.id] = ast.literal_eval(node.value)
        except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
            continue
    return values


def _package(old, new):
    a = (old.get("EXPECTED_VERSION"), old.get("EXPECTED_SHA"))
    b = (new.get("EXPECTED_VERSION"), new.get("EXPECTED_SHA"))
    if a == b:
        return None
    if a[1] == b[1] or (a[1] is None and b[1] is None):
        return f"package {PACKAGE} {a[0]} -> {b[0]}"
    if a[1] is not None and b[1] is not None:
        return f"package commit {str(a[1])[:12]} -> {str(b[1])[:12]}"

    def side(version, sha):
        return f"commit {str(sha)[:12]}" if sha else f"{PACKAGE} {version}"

    return f"package {side(*a)} -> {side(*b)}"


def _logs(old, new):
    """(item, warning)."""
    a, b = old.get("LOGS_DAYS"), new.get("LOGS_DAYS")
    if a == b:
        return None, None
    if b is None:
        return None, LOGS_OFF
    if a is None:
        return f"run logs off -> kept {b} days", None
    return f"run logs kept {a} -> {b} days", None


def _ca(old, new, named, pem, pin):
    def side(values):
        if values.get(pem) is not None:
            return f"CA certificate file {str(values.get(pin) or '')[:8]}"
        if values.get(named) is not None:
            return f"built-in CA certificate {values[named]}"
        return "CA certificate none"

    a, b = side(old), side(new)
    return None if a == b else f"{a} -> {b}"


def _ssh(old, new):
    """(items, warning)."""
    a, b = old.get("SSH"), new.get("SSH")
    if a == b:
        return [], None
    if b is None:
        return [], SSH_OFF
    if a is None:
        return ["SSH tunnel off -> on"], None
    a, b = (dict(x) if isinstance(x, dict) else {} for x in (a, b))
    return [
        f"SSH tunnel's bastion {label} changed"
        for key, label in SSH_FIELDS
        if a.get(key) != b.get(key)
    ], None


def _owner(old, new):
    import json

    def parsed(values):
        try:
            found = json.loads(values.get("OWNER") or "{}")
        except (TypeError, ValueError):
            return {}
        return found if isinstance(found, dict) else {}

    a, b = parsed(old), parsed(new)
    keys = sorted(k for k in set(a) | set(b) if a.get(k) != b.get(k))
    return f"owner settings {', '.join(keys)} changed" if keys else None


def stub_changes(live_code, desired_code):
    """(items, warnings) for a changed stub; ([], []) when either side isn't a readable stub
    (the plan line then stays `update: source_code`)."""
    old, new = baked(live_code), baked(desired_code)
    if old is None or new is None or live_code == desired_code:
        return [], []
    items, warnings = [], []
    item = _package(old, new)
    items += [item] if item else []
    item, warning = _logs(old, new)
    items += [item] if item else []
    warnings += [warning] if warning else []
    for args in (
        ("PG_CA", "PG_CA_PEM", "PG_CA_SHA256"),
        ("MYSQL_CA", "MYSQL_CA_PEM", "MYSQL_CA_SHA256"),
    ):
        item = _ca(old, new, *args)
        items += [item] if item else []
    found, warning = _ssh(old, new)
    items += found
    warnings += [warning] if warning else []
    a, b = old.get("DROPPED_COLUMNS") or "retire", new.get("DROPPED_COLUMNS") or "retire"
    if a != b:
        items.append(f"dropped-column mode {a} -> {b}")
    item = _owner(old, new)
    items += [item] if item else []
    a, b = old.get("MYSQL_SERVER_ID"), new.get("MYSQL_SERVER_ID")
    if a != b and a is not None and b is not None:
        items.append(f"MySQL server_id {a} -> {b}")
    return items, warnings


def config_change(live, desired):
    """The note naming the config keys that change (names only), or None."""
    keys = sorted(k for k in set(live) | set(desired) if live.get(k) != desired.get(k))
    return f"config keys {', '.join(keys)} changed" if keys else None


def secrets_changes(live, desired):
    """One note per Flights secret attached or detached (names only)."""
    return [f"Flights secret {name} attached" for name in sorted(set(desired) - set(live))] + [
        f"Flights secret {name} detached" for name in sorted(set(live) - set(desired))
    ]


def describe(fields, now, d, deletes_warning=""):
    """(items, warnings) for an update step: `fields` (differences()), `now` (observed()) and
    `d` (Desired). `deletes_warning`: the deletes flip's warning, already computed (it's a
    baked change too, so a stub whose only change is that flip isn't `stub code changed`)."""
    items, warnings = [], []
    if "source_code" in fields:
        items, warnings = stub_changes(now["source_code"], d.source_code)
        readable = baked(now["source_code"]) is not None and baked(d.source_code) is not None
    if "config" in fields:
        item = config_change(now["config"], dict(d.config))
        items += [item] if item else []
    if "secrets" in fields:
        items += secrets_changes(now["secrets"], d.secrets)
    if "source_code" in fields and readable and not items and not warnings and not deletes_warning:
        items.append(STUB_ONLY)
    return items, warnings
