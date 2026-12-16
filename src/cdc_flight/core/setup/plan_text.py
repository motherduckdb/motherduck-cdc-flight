"""Setup's approval handle and the public plan lines (the setup interface: the wrapper digest,
and plan_lines in the redacted audit result).

The plan lines are built only from structured values: the deploy plan's steps (command, name,
action, fields), table names, the slot's name, the ingest Flight's cron, setup-check items. Never
from the deploy tool's printed lines, which carry an SSH bastion's user@host:port and a CA file's
summary. Pure: no I/O.
"""

from __future__ import annotations

import hashlib

DIGEST_VERSION = "setup-v1"
KINDS = ("flight", "slot", "schedule", "backfill", "rls", "check", "deploy_file", "dive")


def role(command):
    """A Flight's role as the owner reads it: "preflight" -> 'the "Preflight" Flight',
    "table-action" -> 'the "Table action" Flight'."""
    words = command.replace("_", "-").split("-")
    return f'the "{" ".join([words[0].capitalize(), *words[1:]])}" Flight'


def wrapper_digest(plan_digest, draft_sha256, script_sha256, owner):
    """start's confirmation: the deploy plan's digest (unchanged), bound to the exact draft and
    DBA script and to the owner who approves it."""
    for name, value in (
        ("plan_digest", plan_digest),
        ("draft_sha256", draft_sha256),
        ("script_sha256", script_sha256),
        ("owner", owner),
    ):
        if not isinstance(value, str) or not value or "\n" in value:
            raise ValueError(f"{name} must be one line of text")
    text = "\n".join((DIGEST_VERSION, plan_digest, draft_sha256, script_sha256, owner))
    return hashlib.sha256(text.encode()).hexdigest()


def _line(kind, text):
    if kind not in KINDS:
        raise ValueError(f"unknown plan-line kind {kind!r}")
    return f"{kind}: {text}"


# A count's words, by check id: "20/20" reads "20 of 20 free" (the drill3 batch, the user's
# approved wording, 2026-12-16).
COUNT_WORDS = {"slots": "free", "senders": "free", "tables": "ready"}


def check_word(item):
    """One check item in words: "replica ok", "wal_level logical", "slots 20 of 20 free"; a
    failing item adds " (not ok)"."""
    ident, value = item["id"], item["value"]
    if value is None:
        return f"{ident} ok" if item["ok"] else f"{ident} (not ok)"
    if ident in COUNT_WORDS and "/" in value:
        done, total = value.split("/", 1)
        value = f"{done} of {total} {COUNT_WORDS[ident]}"
    return f"{ident} {value}" + ("" if item["ok"] else " (not ok)")


def plan_lines(
    *, steps, slot, ingest_cron, backfills, rls_opt_in=(), check=(), deploy_file=None, replica=False
):
    """The public plan lines.

    - steps: the deploy plan's steps, dicts with command, action and fields, and optionally changes
      and warnings (run()'s summary `plan`); a Flight's `name` isn't shown, its role is.
    - slot: the replication slot preflight creates (or None if it exists already).
    - ingest_cron: the ingest Flight's schedule once turned on.
    - backfills: ordered (schema.table, estimated rows or None, deferred: bool).
    - rls_opt_in: schema.table names whose every row is mirrored.
    - check: setup-check items, dicts with id, ok and a non-identifying value.
    - deploy_file: run()'s one-line deploy-file status (made with diff=False), or None.
    """
    out = []
    for step in steps:
        what = step["action"]
        if what == "update" and step.get("fields"):
            what = "update: " + ", ".join(step["fields"])
        if step.get("changes"):
            # Baked-setting markers (never values): "run logs 7 days -> off", "SSH tunnel off -> on".
            what += f" ({'; '.join(step['changes'])})"
        if step["command"] == "ingest":
            what += f" (schedule {ingest_cron}, on after preflight)"
        for warning in step.get("warnings") or ():
            # A plan warning is in the digest, so the owner sees it before approving: e.g. a
            # changed connection's "set that secret's PASSWORD first" (names the secret, no value).
            what += f"; warning: {warning}"
        out.append(_line("flight", f"{role(step['command'])}: {what}"))
    if slot:
        out.append(
            _line(
                "slot",
                # A read replica's (T10, the user's approved wording, 2026-12-15).
                f"creates the slot {slot} on the read replica, which holds WAL there until the ingest "
                "Flight reads it"
                if replica
                else f"creates the slot {slot}, which holds WAL until the ingest Flight reads it",
            )
        )
    if backfills:
        parts = []
        for i, (table, rows, deferred) in enumerate(backfills, start=1):
            size = f" (about {rows:,} rows)" if rows is not None else ""
            parts.append(f"{i}. {table}{size}{', deferred' if deferred else ''}")
        out.append(_line("backfill", ", ".join(parts)))
    for table in rls_opt_in:
        out.append(_line("rls", f"{table}: every row is mirrored (opted in)"))
    if check:
        out.append(_line("check", "; ".join(check_word(c) for c in check)))
    if deploy_file:
        out.append(_line("deploy_file", deploy_file.strip()))
    return out
