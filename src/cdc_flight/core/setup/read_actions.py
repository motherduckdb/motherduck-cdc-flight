"""The Setup Flight's read side: bootstrap, reach, check, status and discard (draft joins once the
setup library lands). Pure core: every MotherDuck object change outside cdc_deploy and cdc_ops
(databases, the share, the Dive, a Flight) is a `Deploy` step the entry passes in
(deploy/setup_flight.py), and PostgreSQL is reached only through the adapter's TLS probe, passed
in the same way.

Each action returns an Outcome: the full result (the owner's, for cdc_deploy.setup_runs and the
run's log) and, when the source's public progress changes, its `cdc_ops.setup` update, which the
entry runs through public.py.
"""

import dataclasses
import json
import logging
from dataclasses import dataclass, field

from cdc_flight import alert_rules
from cdc_flight.core.actions.action_types import Refused
from cdc_flight.core.setup import answers as setup_answers
from cdc_flight.core.setup import store

log = logging.getLogger(__name__)

# The approved texts (verbatim). `{...}` fields are filled in the full result only.
TLS_REFUSED = (
    "Setup can't continue for the PostgreSQL server {host} of source {source}: {why}. Setup "
    "verifies every connection against the CA of Amazon RDS and Aurora, or of Supabase. To capture "
    "this server, set the source up by hand with your server's CA file: follow the manual setup "
    "guide (docs/setup-manual.md), and give the source's Flights your CA file with the pg_ca_file setting "
    '(docs/flights.md, "A CA file (--pg-ca-file)"). No Flight was created for this source.'
)
TLS_DISCARD = " To remove its setup records, ask the agent to discard the setup."
WHY_CA_UNKNOWN = "setup has no CA to verify a self-managed server's certificate against"
# The org slug fills the link when the answers carry it; otherwise SECRET_PATH says where. The
# secret holds only the role's password (key PASSWORD): the deploy file names the connection (the
# password-only form).
SECRET_LINK = (
    "https://app.motherduck.com/org/{slug}/settings/secrets?action=create&type=flights"
    "&name={secret}&params=PASSWORD"
)
# With no slug, where to create the secret instead (the user's approved wording, 2026-12-15).
SECRET_PATH = (
    "In MotherDuck, open Settings → Secrets → Flights and add a secret named {secret} with one "
    "key, PASSWORD: the database role's password."
)
WHY_UNTRUSTED = "its TLS certificate isn't signed by the {ca} CA, so MotherDuck can't verify it"
CA_NAMES = {"rds": "Amazon RDS", "aurora": "Amazon RDS", "supabase": "Supabase"}
DISCARD_REFUSED = (
    'Setup has already deployed {source}\'s Flights. Use the "Delete source" action instead.'
)
DISCARD_DRY_RUN = (
    'Discarding the setup of {source} deletes its "Preflight" Flight and its setup records in the '
    "MotherDuck database cdc_deploy. None of the source's other Flights were deployed, and nothing "
    "was captured. Your PostgreSQL database keeps what the setup script created; to remove it, a "
    "DBA runs: {dba}."
)
DISCARD_DONE = (
    'The setup of {source} is discarded: its "Preflight" Flight and its setup records in cdc_deploy '
    "are deleted. The table cdc_ops.audit keeps a record. {left}"
)
# When check never ran, there's no "Preflight" Flight (the user's approved wording, 2026-12-15).
DISCARD_NO_FLIGHT_DRY_RUN = (
    "Discarding the setup of {source} deletes its setup records in the MotherDuck database "
    "cdc_deploy. No Flight was deployed for it, and nothing was captured. Your PostgreSQL database "
    "keeps what the setup script created; to remove it, a DBA runs: {dba}."
)
DISCARD_NO_FLIGHT_DONE = (
    "The setup of {source} is discarded: its setup records in cdc_deploy are deleted. The table "
    "cdc_ops.audit keeps a record. {left}"
)
# After a failed start (start ran; preflight never registered the source): approved texts,
# verbatim, with their optional clauses.
DISCARD_STARTED_DRY_RUN = (
    "Discarding the setup of {source} deletes the Flights setup deployed for it ({flights}), their "
    "run history, and its setup records in the MotherDuck database cdc_deploy{schema}{mirror}. No changes "
    "were captured into MotherDuck.{slot} Your PostgreSQL database also keeps what the setup "
    "script created. To remove it, a DBA runs: {dba}."
)
SCHEMA_DRY_RUN = ", and the empty change-log schema {database}.{source}"
# The mirror database a failed start left, dropped only when empty (the user's approved wording,
# 2026-12-15).
MIRROR_DRY_RUN = ", and the empty MotherDuck database {source}_mirror"
MIRROR_DONE = ", and so is the empty MotherDuck database {source}_mirror"
SLOT_DRY_RUN = (
    " Setup's preflight may have created the replication slot md_cdc_{source} on your PostgreSQL "
    "server; if it exists, it holds WAL until a DBA drops it."
)
DISCARD_STARTED_DONE = (
    "The setup of {source} is discarded: the Flights setup deployed for it and its setup records "
    "in cdc_deploy are deleted{schema}{mirror}. The table cdc_ops.audit keeps a record.{slot} {left}"
)
SCHEMA_DONE = ", and so is the empty change-log schema {database}.{source}"
SLOT_DONE = (
    " The replication slot md_cdc_{source} may still exist on your PostgreSQL server; if it does, "
    "it holds WAL until a DBA drops it."
)
# The deploy's Flight order (deploy_flights.ORDER; a test holds them equal): roles are listed in it.
COMMAND_ORDER = (
    "preflight", "backfill", "compact", "table-action", "table-membership", "apply", "ingest",
    "quarantine", "epoch", "delete-source",
)  # fmt: skip
LEFT_DEFAULT_ROLE = (
    "Your PostgreSQL database still has the publication {publication}, this source's rows in the "
    "heartbeat table public.md_cdc_heartbeat, and the database role {role}, until a DBA runs: "
    "{dba}. The DBA lines drop the heartbeat table only if no other source uses it. The DBA lines "
    "drop the role cdc_{source} too; if you gave that role to another source, skip those lines."
)
LEFT_NAMED_ROLE = (
    "Your PostgreSQL database still has the publication {publication}, this source's rows in the "
    "heartbeat table public.md_cdc_heartbeat, and the database role {role}. You named that role, "
    "so setup leaves it and its grants in place, because another source may use it."
)
# The server checklist items report mode shares with the setup checklist: failing, they send
# setup back to stop A. `version` and `feedback` are a read replica's (version 16 or later there,
# the replica checklist's items): on a primary, whose checklist has no version item, a failing
# version stays at stop B as before.
# `idle_timeout` (PostgreSQL 18): a timeout no longer than the gap between ingest runs; failing, it
# sends setup back to stop A with its own text (STOP_TEXTS), since the checklist has no such item.
SERVER_ITEMS = ("version", "wal_level", "feedback", "slots", "senders", "idle_timeout")
REPLICA_ONLY_SERVER_ITEMS = ("version",)
# A read replica's items that mean a wrong answer, not a server setting: the host answered is a
# primary (`replica`), or a cluster, reader or proxy endpoint, an Aurora reader, or one whose
# sessions reach different servers (`endpoint`). Failing, they send setup back to the answers:
# the owner drafts again with the read replica instance's own endpoint.
ANSWER_ITEMS = ("replica", "endpoint")
# Whose texts check's full result carries, by the stop it sends setup to.
STOP_TEXTS = {
    "s0_answers": ANSWER_ITEMS,
    "a_server": ("idle_timeout",),
    "b_database": ("heartbeat",),
}
# What a previewed action's preview promises (flights/actions.json's decision_fields).
DECISION_FIELDS = {
    "draft": ("draft_sha256",),
    "check": ("draft_sha256", "preflight_flight_id"),
    "discard": ("draft_sha256", "preflight_flight_id", "started_flights"),
    # start: the draft and the wrapper digest (core/setup/write_actions.py).
    "start": ("draft_sha256", "wrapper"),
}


def _decided(action, draft):
    return {name: draft.get(name) for name in DECISION_FIELDS[action]}


@dataclass
class Outcome:
    full: dict
    public: dict | None = None  # the cdc_ops.setup update, or None
    clear: bool = False  # discard: delete the cdc_ops.setup row


@dataclass
class Deploy:
    """The deploy-side steps (deploy/setup_flight.py). Each returns plain data."""

    bootstrap: object = None  # (visibility, org) -> {"created": [...], "already": [...]}
    secret_present: object = None  # (secret_name) -> bool
    create_preflight: object = None  # (source_id, draft) -> flight id
    run_report: object = None  # (flight id) -> report dict, or None while it runs
    delete_flight: object = None  # (flight id, name) -> "deleted" | "missing" | "skipped:<why>"
    registered: object = None  # (source_id) -> bool: a `source` row exists in its store
    egress: object = None  # (region) -> tuple of IPv4 addresses, or None
    org_region: object = None  # () -> the org's MotherDuck region (md_user_info()), or None
    generate: object = None  # (answers) -> {script, checklist}; ValueError refuses
    provider_ca: object = None  # (provider) -> the provider CA's PEM text, or None
    finalize: object = None  # (source_id, draft, tables) -> the new draft's sha256
    tls_probe: object = None  # (host, port, ca_pem) -> the source kind's reach probe
    # discard's DBA lines, from the source kind's adapter (printed for the DBA, never run).
    publication_drop_statement: object = None  # (publication) -> SQL
    heartbeat_statement: object = None  # (heartbeat, source_id, publication) -> SQL
    role_drop_statement: object = None  # (role) -> SQL
    heartbeat_job_unschedule: object = None  # (source_id) -> SQL: a read replica's pg_cron job
    # start's steps (core/setup/write_actions.py).
    plan: object = None  # (source_id, draft, *, disable_ingest) -> the plan's digest, steps, ...
    apply: object = None  # (source_id, draft, *, expect, disable_ingest) -> the apply's summary
    run_preflight: object = None  # (source_id, wait=None) -> preflight's result, slot_created
    trigger_backfill: object = None  # (source_id, "schema.table", queue=()) -> the run, or None
    # status: each idle lane's current table, or None if `since` is under 30 minutes ago.
    backfills_unconfirmed: object = None  # (source_id, lanes, *, since) -> list | None
    # status: each start table's newest backfill, {table: {copied, state, chunks, ...}}.
    backfills_progress: object = None  # (source_id, tables) -> dict
    time_left: object = None  # () -> seconds left in this run (None in tests: no limit)
    mark_running: object = None  # (source_id, progress, registered=False) -> None
    # discard after a failed start.
    slot_drop_statement: object = None  # (slot) -> SQL, the DBA's guarded drop (printed)
    delete_registry: object = None  # (source_id) -> rows deleted from cdc_ops.flights
    delete_flight_named: object = None  # (name) -> "deleted" | "missing" | "skipped:<why>"
    drop_empty_store: object = (
        None  # (source_id, *, dry_run) -> "absent" | "kept: registered" | ...
    )
    # With the durable queue (core.backfill.queue):
    queue_backfills: object = (
        None  # (source_id, tables, batch_id) -> (queued, left, refused), or None
    )
    trigger_worker: object = None  # (source_id) -> the run, or None
    queue_requests: object = (
        None  # (source_id) -> {table: (state, reason_code, reason)}, or None without the queue
    )
    drop_empty_mirror: object = (
        None  # (source_id, *, dry_run) -> "absent" | "kept: not empty" | ...
    )
    extra: dict = field(default_factory=dict)


@dataclass
class Context:
    con: object  # the Flight's own MotherDuck connection
    run_id: str
    user: str  # current_user
    deploy: Deploy
    lease_ttl_s: int = 660


def _draft(ctx, source_id):
    draft, _ = store.current(ctx.con, source_id)
    if draft is None:
        raise Refused(f"no setup draft for {source_id}; run draft first")
    return draft


def _answer(draft, key, default=None):
    return (draft.get("answers") or {}).get(key, default)


def bootstrap(ctx, inputs, *, org, owns_flight):
    """Stop 0: cdc_ops, cdc_deploy, the share and the empty Dive, idempotent and add-only."""
    if not owns_flight:
        raise Refused("current_user doesn't own this Setup Flight")
    if inputs.confirm != f"BOOTSTRAP {org}":
        raise Refused(f"CDC_CONFIRM must be exactly BOOTSTRAP {org}")
    made = ctx.deploy.bootstrap(inputs.visibility, org)
    status = "done" if made.get("created") else "already"
    return Outcome(dict(status=status, action="bootstrap", detail="", **made))


def _refused_answers(detail):
    update = dict(stop="s0_answers", state="failed", code="answers_refused", next_actor="owner")
    full = dict(status="refused", action="draft", code="answers_refused", detail=detail)
    return Outcome(full, update)


def draft(ctx, inputs, *, decide):
    """Stop 0: check the form's answers, generate the server checklist and the DBA script, and
    store them as an append-only draft. Connects to nothing. The deploy file isn't part of a draft:
    check writes it once it knows the published keyed tables."""
    try:
        answers = setup_answers.parse(inputs.answers)
    except setup_answers.AnswerError as exc:
        return _refused_answers(str(exc))  # names the field, never its value
    if answers.source_id != inputs.source_id:
        return _refused_answers("source_id: must equal CDC_SOURCE_ID")
    # No region in the answers: the org's own, so the checklist's network item lists its Flight
    # addresses. It's stored with the answers (check's egress reads it there).
    filled = {}
    if answers.region is None and ctx.deploy.org_region:
        region = ctx.deploy.org_region()
        if region and setup_answers.REGION.fullmatch(region):
            filled = dict(region=region)
            answers = dataclasses.replace(answers, region=region)
    if answers.provider == "self_managed":
        # The refusal writes the source's public setup row; discard removes it.
        text = (
            TLS_REFUSED.format(host=answers.host, source=answers.source_id, why=WHY_CA_UNKNOWN)
            + TLS_DISCARD
        )
        update = dict(stop="s0_answers", state="failed", code="ca_unknown", next_actor="owner")
        full = dict(
            status="refused", action="draft", code="ca_unknown", detail="provider", text=text
        )
        return Outcome(full, update)
    try:
        made = ctx.deploy.generate(answers)
    except ValueError as exc:
        return _refused_answers(str(exc))
    plain = dict(inputs.answers, **filled)
    digest = store.draft_sha256(plain, None, {}, made["script"])
    slug = answers.org_slug
    shown = dict(
        checklist=made["checklist"],
        script=made["script"],
        script_sha256=store.hashlib.sha256(made["script"].encode()).hexdigest(),
        secret_link=(SECRET_LINK if slug else SECRET_PATH).format(slug=slug, secret=answers.secret),
        draft_sha256=digest,
    )
    decide(dict(draft_sha256=digest))  # the dry run records its preview; the real run spends it
    if inputs.dry_run:
        return Outcome(dict(status="would", action="draft", confirm=None, **shown))
    store.add_draft(
        ctx.con, answers.source_id, ctx.user, answers=plain, toml=None, ca_files={},
        script=made["script"], checklist=made["checklist"],
    )  # fmt: skip
    update = dict(
        stop="a_server", state="waiting", code="draft_ok", next_actor="admin",
        secret_name=answers.secret, secret_present=False, org_slug=slug,
        ca_label=CA_NAMES.get(answers.provider), reach=None,
        check=None, failing_items=[], mode=answers.mode,
    )  # fmt: skip
    return Outcome(dict(status="done", action="draft", code="draft_ok", **shown), update)


# Stops after the server's: a passing reach doesn't send setup back from them.
LATER_THAN_A = ("b_database", "c_approval", "c_running", "done", "failed")


def reach(ctx, inputs, *, current_stop=None):
    """After stop A: a TLS probe with no login, against the provider's CA. A pass moves setup to
    stop B, or keeps a later stop (re-testing after a passing check)."""
    draft = _draft(ctx, inputs.source_id)
    host, port = _answer(draft, "host"), _answer(draft, "port", 5432)
    ca_pem = "".join((draft.get("ca_files") or {}).values()) or ctx.deploy.provider_ca(
        _answer(draft, "provider")
    )
    probe = ctx.deploy.tls_probe(host, port, ca_pem)
    code = probe["code"]
    reach_public = {k: probe[k] for k in ("tcp", "tls", "name_match")}
    full = dict(status="done", action="reach", code=code, reach=reach_public, host=host, port=port)
    if code == "reach_ok" and current_stop in LATER_THAN_A:
        update = dict(code=code)
    elif code == "reach_ok":
        update = dict(stop="b_database", state="waiting", code=code, next_actor="dba")
    else:
        update = dict(stop="a_server", state="failed", code=code, next_actor="admin")
        if code == "reach_untrusted":
            ca = CA_NAMES.get(_answer(draft, "provider"), "Amazon RDS")
            full["text"] = (
                TLS_REFUSED.format(
                    host=host, source=inputs.source_id, why=WHY_UNTRUSTED.format(ca=ca)
                )
                + TLS_DISCARD
            )
    return Outcome(full, dict(update, reach=reach_public))


def _classify(report, egress_item):
    """check's verdict from report mode's items: (code, stop, next_actor, failing_items)."""
    items = {i["id"]: i for i in report["check"]}
    if any(not items.get(i, {}).get("ok", True) for i in ANSWER_ITEMS):
        return "check_wrong_host", "s0_answers", "owner", []
    replica = "replica" in items  # report mode's read-replica items
    server = [i for i in SERVER_ITEMS if replica or i not in REPLICA_ONLY_SERVER_ITEMS]
    failing_server = [i for i in server if not items.get(i, {}).get("ok", True)]
    if failing_server:
        return "check_failed", "a_server", "admin", failing_server
    if not items.get("slot_leftover", {}).get("ok", True):
        return "slot_leftover", "b_database", "dba", []
    if not report.get("ready"):
        return "check_failed", "b_database", "dba", []
    return "check_ok", "c_approval", "owner", []


def check(ctx, inputs, *, decide):
    """After stop B: create (or update) the source's Preflight Flight and run it in report mode.
    Its id stays in cdc_deploy: no cdc_ops.flights row until start."""
    draft = _draft(ctx, inputs.source_id)
    secret = _answer(draft, "secret") or f"cdc_{inputs.source_id}_pg"
    if not ctx.deploy.secret_present(secret):
        update = dict(
            stop="b_database", state="waiting", code="secret_missing", next_actor="dba",
            secret_name=secret, secret_present=False,
        )  # fmt: skip
        full = dict(status="refused", action="check", code="secret_missing", detail=secret)
        return Outcome(full, update)
    decided = _decided("check", draft)
    if inputs.dry_run:
        decide(decided)
        would = "update" if decided["preflight_flight_id"] else "create"
        return Outcome(
            dict(
                status="would",
                action="check",
                detail=f'{would} the "Preflight" Flight',
                confirm=None,
            )
        )
    decide(decided)  # spends the preview, or refuses
    flight_id = ctx.deploy.create_preflight(inputs.source_id, draft)
    draft = dict(draft, preflight_flight_id=flight_id)
    try:
        full, update = _checked(ctx, inputs, draft, flight_id, secret)
    except Exception as exc:
        # The Flight exists now: the run's record must name it, whatever went wrong after, so
        # discard can find it (store.current reads it from this run).
        update = dict(stop="b_database", state="failed", code="check_failed", next_actor="owner")
        full = dict(status="failed", action="check", code="check_failed", error=type(exc).__name__)
    return Outcome(dict(full, preflight_flight_id=flight_id), update)


def _checked(ctx, inputs, draft, flight_id, secret):
    """check after its Flight exists: run it in report mode and read the report."""
    report = ctx.deploy.run_report(flight_id)
    if report is None:
        update = dict(stop="b_database", state="running", code="check_waiting", next_actor="owner")
        return dict(status="waiting", action="check", code="check_waiting"), update
    if report.get("status") != "report":
        update = dict(stop="b_database", state="failed", code="check_failed", next_actor="dba")
        return dict(status="done", action="check", code="check_failed", report=report), update
    region = _answer(draft, "region")
    listed = ctx.deploy.egress(region) if region else None
    client = (report.get("full") or {}).get("client_addr")
    egress = dict(
        id="egress", ok=True, value="match" if listed and client in listed else "unlisted"
    )
    code, stop, actor, failing = _classify(report, egress)
    items = [*report["check"], egress]
    full = dict(status="done", action="check", code=code, report=report, egress=egress["value"])
    # A read replica's failing items carry the owner's text (preflight's report, full.texts): only
    # the texts of the stop check sends setup to. Back at the answers, the host's; at stop B, the
    # heartbeat's. At stop A the checklist's items say it, except idle_timeout, which carries its own.
    texts = (report.get("full") or {}).get("texts") or {}
    said = [texts[i] for i in STOP_TEXTS.get(stop, ()) if texts.get(i)]
    if said:
        full["text"] = " ".join(said)
    if code == "check_ok":
        # The deploy file, now that the publication's keyed tables are known: a new revision.
        tables = [tuple(t["table"].split(".", 1)) for t in report["full"]["tables"] if t["ok"]]
        full["draft_sha256"] = ctx.deploy.finalize(inputs.source_id, draft, tables)
    update = dict(
        stop=stop, state="ok" if code == "check_ok" else "failed", code=code, next_actor=actor,
        check=items, failing_items=failing, secret_name=secret, secret_present=True,
    )  # fmt: skip
    return full, update


def status(ctx, inputs, *, rows):
    """Where setup stands. `rows`: {source_id: public body} from cdc_ops.setup. With CDC_BACK_TO=A
    (the person said the script stopped on server settings), setup goes back to stop A with the
    checklist ids given."""
    if inputs.back_to == "A":
        update = dict(
            stop="a_server", state="waiting", code="back_to_a", next_actor="admin",
            failing_items=list(inputs.items),
        )  # fmt: skip
        return Outcome(dict(status="done", action="status", code="back_to_a"), update)
    if inputs.source_id is not None:
        body = rows.get(inputs.source_id)
        if body is None:
            raise Refused(f"no setup for {inputs.source_id}")
        full = dict(status="done", action="status", setups={inputs.source_id: body})
        out = _backfills_check(ctx, inputs.source_id, body, full) or Outcome(full)
        return _backfills_progress(ctx, inputs.source_id, body, out)
    return Outcome(dict(status="done", action="status", setups=rows))


# How many backfills start's tables run at once (the user's ruling, 2026-12-12: two, like bulk
# resync). start splits the tables into this many lanes and triggers each lane's first table with
# the rest as its CDC_BACKFILL_QUEUE; each run hands off to its lane's next table when its chain
# ends (chain.hand_off). A queue on a manual run can open another lane, the same power as
# triggering a backfill by hand: the cap is start's lanes.
BACKFILLS_IN_FLIGHT = 2


def lanes_of(tables):
    """The tables in BACKFILLS_IN_FLIGHT lanes, round-robin in plan order (empty lanes left out)."""
    lanes = [list(tables[i::BACKFILLS_IN_FLIGHT]) for i in range(BACKFILLS_IN_FLIGHT)]
    return [lane for lane in lanes if lane]


# status's fail-safe for start's backfills (the user's approved wording, 2026-12-12): a backfill
# run that couldn't claim its table's generation ends "busy" and nothing triggers it again.
BACKFILL_UNCONFIRMED = (
    "The backfill of the table {table} hasn't started yet. If it doesn't start within the hour, "
    'ask the agent to run the "Start first copy" action on it.'
)


def _backfills_check(ctx, source_id, body, full):
    """After start is done: the tables it triggered a backfill for that show no sign of starting
    in cdc_ops.apply_status (no row, or not_started) once start has been done 30 minutes. Sets
    code backfill_unconfirmed with those tables, and back to start_ok once they've all started.
    None when there's nothing to check or nothing changes."""
    if body.get("stop") != "done" or body.get("code") not in ("start_ok", "backfill_unconfirmed"):
        return None
    progress = body.get("progress") or {}
    tables = list(progress.get("backfills") or ())
    if progress.get("queue"):  # queued tables wait their turn; apply restarts the queue
        return None
    if not tables or ctx.deploy.backfills_unconfirmed is None:
        return None
    since = body.get("at") if body.get("code") == "start_ok" else None
    unconfirmed = ctx.deploy.backfills_unconfirmed(source_id, lanes_of(tables), since=since)
    if unconfirmed is None:  # start finished less than 30 minutes ago
        return None
    if unconfirmed:  # a source upgraded into the queue: a table with a request waits its turn
        asked = _queue_requests(ctx, source_id) or {}
        unconfirmed = [t for t in unconfirmed if asked.get(t, ("held",))[0] == "held"]
    if unconfirmed:
        detail = " ".join(BACKFILL_UNCONFIRMED.format(table=t) for t in unconfirmed)
        update = dict(code="backfill_unconfirmed", unconfirmed=unconfirmed, next_actor="owner")
        full = dict(full, code="backfill_unconfirmed", unconfirmed=unconfirmed, detail=detail)
        return Outcome(full, update)
    if body.get("code") == "backfill_unconfirmed":
        return Outcome(dict(full, code="start_ok"), dict(code="start_ok", unconfirmed=[]))
    return None


# status's per-table progress of start's backfills (the user's approved wording, 2026-12-16).
BACKFILL_WAITING = "The backfill of the table {table} is waiting to start."
BACKFILL_COPYING = "The backfill is copying the table {table}: {n} of ~{m} chunks."
BACKFILL_COPYING_NO_TOTAL = "The backfill is copying the table {table}: {n} chunks so far."
BACKFILL_CATCHING_UP = (
    "The backfill has copied the table {table} and is applying the changes made since it started."
)
BACKFILL_COPIED = "The table {table} is copied."
BACKFILL_FAILED = (
    'The backfill of the table {table} failed: {error}. Use the "Resync" action on it to try again.'
)
# A table with no replica yet: "Resync" is refused (resync_check), "Start first copy" isn't.
BACKFILL_FIRST_FAILED = (
    "The backfill of the table {table} failed: {error}. Ask the agent to run the "
    '"Start first copy" action on it to try again.'
)
# A done setup while start's backfills copy its tables (approved 2026-12-15): the Dive's
# backfillProgress (dive/src/setup/text.ts), under the same condition.
BACKFILL_PROGRESS = "Setup is done. The backfills are copying the tables: {n} of {m} copied."
# A read replica's backfill waits (backfill_runs.status): the Dive's table line, verbatim
# (REPLICA_WAITS in dive/src/model.ts) after the table's name, as the Dive's row shows it, in
# place of the copying line.
REPLICA_WAITS = {
    "waiting_for_replay": "Waiting for the read replica to replay up to the backfill’s start",
    "waiting_past_replay": "Waiting for a commit past the read replica’s replay position",
    "waiting_for_primary": "Waiting for the primary to log a standby snapshot",
}
# A generation still running (the Dive's ACTIVE_GENERATION) and one that ended without a copy.
ACTIVE_GENERATION = ("snapshotting", "catching_up")
ENDED_GENERATION = ("failed", "abandoned")


# A rebuild request's say over a table that isn't copied yet (core.backfill.queue).
QUEUE_WAITING = ("queued", "retry_wait")
QUEUE_CANCELLED = ("cancelling", "cancelled")
BACKFILL_CANCELLED = (
    'The backfill of the table {table} was cancelled. Ask the agent to run the "Start first copy" '
    "action on it to copy it."
)


BACKFILL_HELD = (
    "The table {table} is held, so it isn't queued for its first copy. The Dive shows why on the "
    'table; once that is fixed, ask the agent to run the "Start first copy" action on it.'
)
BACKFILL_NOT_QUEUED = (
    "The table {table} isn't queued for its first copy. Ask the agent to run the \"Start first "
    'copy" action on it.'
)


def _blocked_why(code, reason):
    """A blocked request's words (alert_rules.QUEUE_REASONS), never its stored free text, but
    for a refusal's first line, which is written for the owner."""
    first = (reason or "").strip().split("\n", 1)[0].strip().rstrip(".")
    if code == "refused" and first:
        return first
    what, fix = alert_rules.QUEUE_REASONS.get(code, alert_rules.QUEUE_REASON_UNKNOWN)
    return f"{what} (first: {fix})" if fix else what


def backfill_states(tables, seen, unconfirmed, requests=None, *, all_asked=True):
    """Each of start's tables (plan order) with its state and owner line. `seen`: table ->
    {copied, state, chunks, chunks_total, run_status, error, mirrored}, from its newest
    generation (the Dive's setupStatus and tableStatus rules) and whether apply_status shows a
    replica of it. `unconfirmed`: the lane rule's tables.

    copied (any generation published, or later replaced) wins. Then the newest generation:
    running is copying (n of ~m chunks, m never below n; a read replica's wait in its place)
    or catching_up; ended is failed. No generation yet: not_started if the lane rule flags
    it, else waiting.

    `requests` (a source that uses the queue): table -> (state, reason_code, reason) of its
    newest request. A queued or
    retrying one is waiting and a blocked one failed, whatever its last generation did; a
    cancelled one is cancelled. With no request and no generation a held table says so.
    `all_asked` (start queued its tables): any other such table isn't queued, never waiting.
    A start from before the queue may still have a lane that hands its tables over."""
    out = []
    lanes = {t: n for n, lane in enumerate(lanes_of(tables)) for t in lane}
    for table in tables:
        row = seen.get(table) or {}
        chunks, total = row.get("chunks"), row.get("chunks_total")
        if total is not None:
            total = max(total, chunks or 0)
        gen = row.get("state")
        wait = REPLICA_WAITS.get(row.get("run_status") or "")
        asked, code, reason = (requests or {}).get(table) or (None, None, None)
        failed = BACKFILL_FAILED if row.get("mirrored") else BACKFILL_FIRST_FAILED
        if row.get("copied"):
            state, text = "copied", BACKFILL_COPIED.format(table=table)
        elif asked in QUEUE_WAITING:
            state, text = "waiting", BACKFILL_WAITING.format(table=table)
        elif asked == "blocked":
            state, text = "failed", failed.format(table=table, error=_blocked_why(code, reason))
        elif (
            requests is not None
            and gen is None
            and (asked == "held" or (asked is None and all_asked))
        ):
            line = BACKFILL_HELD if asked == "held" else BACKFILL_NOT_QUEUED
            state, text = "failed", line.format(table=table)
        elif asked in QUEUE_CANCELLED and gen not in ACTIVE_GENERATION:
            state, text = "failed", BACKFILL_CANCELLED.format(table=table)
        elif gen in ACTIVE_GENERATION:
            state = "copying" if gen == "snapshotting" else "catching_up"
            if wait:
                text = f"{table}: {wait}"
            elif gen == "catching_up":
                text = BACKFILL_CATCHING_UP.format(table=table)
            elif total:
                text = BACKFILL_COPYING.format(table=table, n=f"{chunks or 0:,}", m=f"{total:,}")
            else:
                text = BACKFILL_COPYING_NO_TOTAL.format(table=table, n=f"{chunks or 0:,}")
        elif gen in ENDED_GENERATION:
            error = (row.get("error") or "").strip().split("\n", 1)[0].strip().rstrip(".")
            error = error or "unknown error"
            state, text = "failed", failed.format(table=table, error=error)
        elif table in unconfirmed:
            state, text = "not_started", BACKFILL_UNCONFIRMED.format(table=table)
        else:
            state, text = "waiting", BACKFILL_WAITING.format(table=table)
        out.append(
            dict(table=table, lane=lanes[table], state=state, chunks=chunks, chunks_total=total,
                 wait=row.get("run_status") if wait else None, text=text)
        )  # fmt: skip
    return out


def backfill_summary(states, unconfirmed):
    """The Dive's progress line: while a table not copied still has work ahead (a running
    generation, or none yet) and no table is flagged as not started."""
    copied = sum(s["state"] == "copied" for s in states)
    ahead = any(s["state"] not in ("copied", "failed") for s in states)
    if unconfirmed or not ahead:
        return None
    return BACKFILL_PROGRESS.format(n=copied, m=len(states))


def _queue_requests(ctx, source_id):
    """The source's rebuild requests, however its setup started; None when it doesn't use the
    queue or they can't be read."""
    if ctx.deploy.queue_requests is None:
        return None
    try:
        return ctx.deploy.queue_requests(source_id)
    except Exception as e:  # status's own result still stands
        log.warning("status: the rebuild queue couldn't be read (%s)", type(e).__name__)
        return None


def _backfills_progress(ctx, source_id, body, out):
    """A done setup's status: each of start's tables' backfill, in the full result only (the
    public body is unchanged: the Dive reads cdc_ops itself)."""
    tables = list((body.get("progress") or {}).get("backfills") or ())
    if body.get("stop") != "done" or not tables or ctx.deploy.backfills_progress is None:
        return out
    code = out.full.get("code", body.get("code"))
    unconfirmed = out.full.get("unconfirmed", body.get("unconfirmed")) or ()
    unconfirmed = list(unconfirmed) if code == "backfill_unconfirmed" else []
    try:
        seen = ctx.deploy.backfills_progress(source_id, tables)
    except Exception as e:  # display only: status's own result and update still stand
        log.warning("status: the backfills' progress couldn't be read (%s)", type(e).__name__)
        return out
    all_asked = bool((body.get("progress") or {}).get("queue"))
    requests = _queue_requests(ctx, source_id)
    states = backfill_states(tables, seen, unconfirmed, requests, all_asked=all_asked)
    lines = [s["text"] for s in states]
    summary = backfill_summary(states, unconfirmed)
    full = dict(out.full, backfills=states, backfill_lines=[summary, *lines] if summary else lines)
    return dataclasses.replace(out, full=full)


HEARTBEAT = "public.md_cdc_heartbeat"


# The headings of a read replica's discard lines (T12, the user's approved wording, 2026-12-15).
ON_REPLICA = (
    "On the read replica, as the CDC role or a role with replication (on RDS, rds_replication):"
)
ON_PRIMARY = "On the primary, as the admin that ran the setup script:"


def _dba_lines(ctx, source_id, draft, *, slot=False):
    """discard's DBA lines, in order: after a failed start that reached preflight, the slot's
    guarded drop; the publication, the heartbeat block (this source's rows; the table only if
    nothing else uses it) and, for the default role only, its guarded drop. The SQL comes from the
    source kind's adapter: core holds none."""
    publication = f"md_cdc_{source_id}_pub"
    role = _answer(draft, "role") or f"cdc_{source_id}"
    default_role = role == f"cdc_{source_id}"
    replica = _answer(draft, "mode") == "replica"
    slot_line = [ctx.deploy.slot_drop_statement(f"md_cdc_{source_id}")] if slot else []
    primary = [ctx.deploy.heartbeat_job_unschedule(source_id)] if replica else []
    primary += [
        ctx.deploy.publication_drop_statement(publication),
        ctx.deploy.heartbeat_statement(HEARTBEAT, source_id, None),
    ]
    if default_role:
        primary.append(ctx.deploy.role_drop_statement(role))
    if not replica:
        lines = slot_line + primary
    else:
        # A read replica's lines, by host (T12): the slot is on the read replica, everything else
        # on the primary, where the DBA script made it.
        lines = (["-- " + ON_REPLICA, *slot_line] if slot_line else []) + [
            "-- " + ON_PRIMARY,
            *primary,
        ]
    return publication, role, default_role, "\n".join(lines)


def _roles(source_id, names):
    """The Flights by role, in the deploy's order: 'the "Preflight" Flight, the "Ingest" Flight'."""
    from cdc_flight.core.setup.plan_text import role

    prefix = f"cdc-{source_id}-"
    commands = {n[len(prefix) :] if n.startswith(prefix) else n for n in names}
    ordered = [c for c in COMMAND_ORDER if c in commands]
    ordered += sorted(commands - set(COMMAND_ORDER))
    return ", ".join(role(c) for c in ordered)


def discard(ctx, inputs, *, decide):
    """The exit for a setup abandoned before it registered the source: delete the Flights setup
    created (check's Preflight Flight, and every Flight a failed start recorded), any registry rows,
    an empty change-log schema, and the setup records. Refused once the source is registered."""
    source = inputs.source_id
    if inputs.confirm != f"DISCARD {source}":
        raise Refused(f"CDC_CONFIRM must be exactly DISCARD {source}")
    if ctx.deploy.registered(source):
        return Outcome(
            dict(status="refused", action="discard", detail=DISCARD_REFUSED.format(source=source))
        )
    draft, flight = store.current(ctx.con, source)
    if draft is None:
        return Outcome(dict(status="already", action="discard", detail=""), clear=True)
    began = store.started(ctx.con, source)
    flights = {f["name"]: f["flight_id"] for f in began["flights"]}
    if flight:
        flights.setdefault(f"cdc-{source}-preflight", flight)
    publication, role, default_role, dba = _dba_lines(
        ctx, source, draft, slot=began["reached_preflight"]
    )
    decided = dict(
        _decided("discard", dict(draft, started_flights=None)),
        started_flights=sorted(f"{n}={i}" for n, i in flights.items()) if began["ran"] else None,
    )
    if not began["ran"]:
        return _discard_before_start(ctx, inputs, decide, decided, flight, publication, role,
                                     default_role, dba)  # fmt: skip
    from cdc_flight.core.runtime.config import DEFAULT_DATABASE

    fill = dict(source=source, database=DEFAULT_DATABASE)
    slot = began["reached_preflight"]
    if inputs.dry_run:
        decide(decided)
        store_state = ctx.deploy.drop_empty_store(source, dry_run=True)
        mirror_state = _drop_mirror(ctx, source, dry_run=True)
        text = DISCARD_STARTED_DRY_RUN.format(
            source=source, flights=_roles(source, flights),
            schema=SCHEMA_DRY_RUN.format(**fill) if store_state == "would drop" else "",
            mirror=MIRROR_DRY_RUN.format(**fill) if mirror_state == "would drop" else "",
            slot=SLOT_DRY_RUN.format(**fill) if slot else "", dba=dba,
        )  # fmt: skip
        return Outcome(
            dict(status="would", action="discard", detail=text, confirm=f"DISCARD {source}")
        )
    decide(decided)
    deleted = {
        name: (ctx.deploy.delete_flight(fid, name) if fid else ctx.deploy.delete_flight_named(name))
        for name, fid in flights.items()
    }
    registry = ctx.deploy.delete_registry(source)
    store_state = ctx.deploy.drop_empty_store(source, dry_run=False)
    mirror_state = _drop_mirror(ctx, source, dry_run=False)
    store.delete_source(ctx.con, source)
    left = (LEFT_DEFAULT_ROLE if default_role else LEFT_NAMED_ROLE).format(
        publication=publication, role=role, dba=dba, source=source
    )
    text = DISCARD_STARTED_DONE.format(
        source=source, schema=SCHEMA_DONE.format(**fill) if store_state == "dropped" else "",
        mirror=MIRROR_DONE.format(**fill) if mirror_state == "dropped" else "",
        slot=SLOT_DONE.format(**fill) if slot else "", left=left,
    )  # fmt: skip
    full = dict(
        status="done", action="discard", code="discard_ok", detail=text, flights=deleted,
        registry_rows=registry, store=store_state, mirror=mirror_state,
    )  # fmt: skip
    return Outcome(full, clear=True)


def _drop_mirror(ctx, source, *, dry_run):
    """The mirror database a failed start left, if the deploy can drop it."""
    drop = ctx.deploy.drop_empty_mirror
    return "absent" if drop is None else drop(source, dry_run=dry_run)


def _discard_before_start(
    ctx, inputs, decide, decided, flight, publication, role, default_role, dba
):  # fmt: skip
    """No start ran: only check's Preflight Flight and the setup records."""
    source = inputs.source_id
    if inputs.dry_run:
        decide(decided)
        text = (DISCARD_DRY_RUN if flight else DISCARD_NO_FLIGHT_DRY_RUN).format(
            source=source, dba=dba
        )
        return Outcome(
            dict(status="would", action="discard", detail=text, confirm=f"DISCARD {source}")
        )
    decide(decided)
    deleted = ctx.deploy.delete_flight(flight, f"cdc-{source}-preflight") if flight else None
    store.delete_source(ctx.con, source)
    left = (LEFT_DEFAULT_ROLE if default_role else LEFT_NAMED_ROLE).format(
        publication=publication, role=role, dba=dba, source=source
    )
    full = dict(
        status="done", action="discard", code="discard_ok",
        detail=(DISCARD_DONE if flight else DISCARD_NO_FLIGHT_DONE).format(source=source, left=left),
        preflight_flight=deleted,
    )  # fmt: skip
    return Outcome(full, clear=True)


def dumps(value):
    return json.dumps(value, sort_keys=True, default=str)
