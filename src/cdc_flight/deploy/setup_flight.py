"""The Setup Flight: one per org, owner-only, no schedule, no RUN grants and no Flights secret. Every
surface (an agent with SQL and the Flight tools, the Dive, the CLI) drives it with CDC_ACTION.

This is its entry. The actions themselves are core/setup/read_actions.py; what they change outside
cdc_deploy and cdc_ops (databases, the cdc_ops share, the operations Dive, the source's Preflight
Flight) is done here, in the deploy package, and passed in as `read_actions.Deploy` steps.

Every run writes two records:
- the full result to the owner-only `cdc_deploy.setup_runs` and to this run's log line;
- the public part, through core/setup/public.py only, to `cdc_ops.setup` and the `cdc_ops.audit`
  row, which the operations Dive reads.
"""

import json
import logging
import os
import time
import uuid

import duckdb

from cdc_flight.core.actions.action_base import (
    EXIT,
    NO_PREVIEW,
    PREVIEW_MINUTES,
    InputError,
    envelope,
    run_id_from,
    whois,
)
from cdc_flight.core.actions.action_types import Refused
from cdc_flight.core.ops import ops
from cdc_flight.core.runtime.config import quoted
from cdc_flight.core.runtime.flightlog import Run
from cdc_flight.core.setup import inputs as setup_inputs
from cdc_flight.core.setup import public, read_actions, store, write_actions

logger = logging.getLogger(__name__)

OPS = ops.DATABASE
DEPLOY = store.DATABASE
# The Flight's max_runtime_sec: the lease outlives a run by a minute.
MAX_RUNTIME_S = 600
LEASE_TTL_S = MAX_RUNTIME_S + 60
# check's wait for the Preflight Flight's report.
REPORT_WAIT_S = 420
REPORT_POLL_S = 10
# A run's terminal statuses (MotherDuck's Flights docs; a real run reads PENDING, RUNNING, then one
# of these). run_report waits until the status is one of them: any other value, including one
# MotherDuck adds later, counts as still running. Older clients prefix RUN_STATUS_.
RUN_TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED")
LEASED = ("draft", "reach", "check", "discard", "start")
ORG_DIVE_STEP = (
    "Make the operations Dive viewable by your org in the MotherDuck UI (the Dive's share "
    "settings); the cdc_ops share is already visible to the org. Where the MotherDuck connector's "
    "grant_access accepts Dives, it does the same (resource_type dive, grantee organization, "
    "permission read)."
)


def _exists(con, database):
    return bool(
        con.execute(
            "SELECT 1 FROM duckdb_databases() WHERE database_name = ?", [database]
        ).fetchall()
    )


def _attach(con, database):
    """Attach an existing MotherDuck database (workspace mode attaches only those present at
    connect). False when it doesn't exist."""
    from cdc_flight.core.apply.attach import attach_motherduck

    if _exists(con, database):
        return True
    store_db = con.execute("SELECT current_database()").fetchone()[0]
    return attach_motherduck(con, store_db, database)


# ---- the Flight's own definition ------------------------------------------------------------

NAME = "cdc-setup"


def definition(package, version):
    """The Setup Flight as deploy_flights creates one (MD(con).create): its stub bakes nothing but
    the release, every config key is declared blank, and it has no schedule and no secret. The
    one definition for every path that creates it (the CLI's `setup bootstrap`, the published
    stub). `package`: a release X.Y.Z, or a merged commit."""
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
    from cdc_flight.deploy import build_flight, deploy_flights

    return deploy_flights.Desired(
        command="setup",
        name=NAME,
        source_code=build_flight.stub("setup", package, version),
        requirements_txt=build_flight.requirements(package),
        config=dict.fromkeys(FLIGHT_CONFIG["setup"], ""),
        secrets=(),
        instance=None,
        max_runtime_sec=MAX_RUNTIME_S,
        schedule=None,
        chart=build_flight.chart("setup"),
    )


# ---- the deploy-side steps -------------------------------------------------------------------


# The Setup Flight's registry row (spec: one per org, source '*', command 'setup'): the CLI
# (setup_cli.FIND) and the Dive (flights.ts ORG_WIDE) find the Flight only through it.
REGISTRY_SOURCE = "*"
REGISTRY_COMMAND = "setup"


def register_self(con, flight_id, user):
    """Write this Setup Flight's cdc_ops.flights row, or keep it when it already names
    `flight_id`: True when written. Only the ('*', 'setup') row is touched, never the
    notifier's ('*', 'notify') row or any source's."""
    from cdc_flight.deploy import origin
    from cdc_flight.ops_schema import FLIGHTS

    writer = ops.Ops(con, None, REGISTRY_SOURCE, OPS)
    writer._schema(FLIGHTS)
    key = [REGISTRY_SOURCE, REGISTRY_COMMAND]
    writer.execute("BEGIN TRANSACTION")
    try:
        row = writer.execute(
            "SELECT flight_id FROM {o}flights WHERE source_id = ? AND command = ?", key
        ).fetchone()
        if row is not None and row[0] == flight_id:
            writer.execute("ROLLBACK")
            return False
        version = origin.version()
        writer.execute("DELETE FROM {o}flights WHERE source_id = ? AND command = ?", key)
        writer.execute(
            "INSERT INTO {o}flights (source_id, command, flight_id, flight_name, package, "
            "package_version, written_at, written_by, schedule, interval_s, schedule_since, "
            "max_runtime_sec) VALUES (?, ?, ?, ?, ?, ?, current_timestamp, ?, 'none', NULL, "
            "current_timestamp, ?)",
            [*key, flight_id, NAME, version, version, user, MAX_RUNTIME_S],
        )
        writer.execute("COMMIT")
    except BaseException:
        try:  # a failed COMMIT or a lost connection has no transaction left to roll back
            writer.execute("ROLLBACK")
        except Exception:
            pass
        raise
    return True


def make_bootstrap(con, user=None, flight_id=None):
    """`flight_id`: this run's own Flight (MOTHERDUCK_FLIGHT_ID), registered in cdc_ops.flights;
    None outside a Flight."""

    def bootstrap(visibility, org):
        from cdc_flight.deploy import deploy_dive

        created, already = [], []
        for database in (OPS, DEPLOY):
            (already if _attach(con, database) else created).append(database)
            if database in created:
                deploy_dive.create_database(con, database)
        deploy_dive.create_schema(con, OPS)
        store.ensure(con)
        if flight_id:
            (created if register_self(con, flight_id, user) else already).append("registry")
        shares = con.execute(
            "SELECT url FROM MD_LIST_DATABASE_SHARES() WHERE name = ?", [OPS]
        ).fetchall()
        if shares:
            url = shares[0][0]
            already.append("share")
        else:
            access = (
                "ACCESS ORGANIZATION, VISIBILITY DISCOVERABLE"
                if visibility == "org"
                else "ACCESS RESTRICTED, VISIBILITY HIDDEN"
            )
            url = con.execute(
                f"CREATE SHARE {quoted(OPS)} FROM {quoted(OPS)} ({access}, UPDATE AUTOMATIC)"
            ).fetchone()[0]
            created.append("share")
        titled = con.execute(
            "SELECT count(*) FROM MD_LIST_DIVES() WHERE title = ?", [deploy_dive.TITLE]
        ).fetchone()[0]
        if titled:
            already.append("dive")
        else:
            content = deploy_dive.dive_source(url)
            for statement in deploy_dive.dive_statements(con, deploy_dive.TITLE, content, url):
                con.execute(statement).fetchall()
            created.append("dive")
        out = dict(created=created, already=already, share=url, dive_visibility=visibility)
        if visibility == "org":
            # No SQL function shares a Dive with the org: the owner's one UI step (setup-manual.md 10.3).
            out["next_steps"] = [ORG_DIVE_STEP]
        return out

    return bootstrap


def make_secret_present(con):
    def secret_present(name):
        return bool(
            con.execute(
                "SELECT 1 FROM duckdb_secrets() WHERE name = ? AND type = 'flights'",
                [name.lower()],
            ).fetchall()
        )

    return secret_present


def make_registered(con):
    def registered(source_id):
        """A `source` row exists in the source's store: delete_source's own check."""
        from cdc_flight.core.actions.delete_source import registered as has_source_row
        from cdc_flight.core.runtime.config import DEFAULT_DATABASE

        if not _attach(con, DEFAULT_DATABASE):
            return False
        have = con.execute(
            "SELECT 1 FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? "
            "AND table_name = 'source'",
            [DEFAULT_DATABASE, source_id],
        ).fetchall()
        if not have:
            return False
        prefix = f"{quoted(DEFAULT_DATABASE)}.{quoted(source_id)}."
        return has_source_row(lambda sql: con.execute(sql.replace("{s}", prefix)))

    return registered


def make_delete_flight(con, user):
    def delete_flight(flight_id, name):
        from cdc_flight.core.runtime.flight_schedules import _get, _missing

        try:
            found, owner, _ = _get(con, flight_id)
        except Exception as exc:
            return "missing" if _missing(exc) else f"failed:{type(exc).__name__}"
        if found != name:
            return "skipped:renamed"
        if owner != user:
            return "skipped:owner"
        con.execute("SELECT * FROM MD_DELETE_FLIGHT(flight_id := ?::UUID)", [flight_id]).fetchall()
        return "deleted"

    return delete_flight


def make_run_report(con, *, wait=REPORT_WAIT_S, poll=REPORT_POLL_S):
    def run_report(flight_id):
        """Run the Preflight Flight with CDC_CREATE_OBJECTS=report and read its one JSON line
        back from the run's log. None if it hasn't finished within `wait`. A run is named by
        (flight_id, run_number): MD_GET_FLIGHT_RUN and MD_GET_FLIGHT_LOGS take no run_id."""
        flight, number = con.execute(
            "SELECT flight_id, run_number FROM MD_RUN_FLIGHT(flight_id := ?::UUID, "
            "config := MAP {'CDC_CREATE_OBJECTS': 'report'})",
            [flight_id],
        ).fetchone()
        run = [str(flight), int(number)]
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            state = con.execute(
                "SELECT status::VARCHAR FROM MD_GET_FLIGHT_RUN(flight_id := ?::UUID, "
                "run_number := ?)",
                run,
            ).fetchone()[0]
            # A NULL status (none yet) counts as running, as any unknown one does.
            if (state or "").removeprefix("RUN_STATUS_") in RUN_TERMINAL:
                break
            time.sleep(poll)
        else:
            return None
        # Newest line first, by line_number: the report is the run's last JSON line.
        for (line,) in con.execute(
            "SELECT line FROM MD_GET_FLIGHT_LOGS(flight_id := ?::UUID, run_number := ?) "
            "ORDER BY line_number DESC",
            run,
        ).fetchall():
            try:
                value = json.loads(line)
            except (TypeError, ValueError):
                continue
            if isinstance(value, dict) and value.get("status") in ("report", "refused"):
                return value
        return dict(status="failed", run_state=state)

    return run_report


def generate(answers):
    """draft's generated parts: the server checklist (with the region's Flight egress addresses)
    and the DBA script. A read replica setup refuses can't-set-up providers and endpoints (ValueError)."""
    from cdc_flight.core.setup import egress
    from cdc_flight.sources.postgres import setup as pg_setup

    items = pg_setup.checklist(answers, egress.addresses(answers.region))
    return dict(
        checklist=[dict(id=i.id, text=i.text) for i in items],
        script=pg_setup.dba_script(answers),
    )


def provider_ca(provider):
    """The provider's CA as PEM text (rds and aurora: rds-global; supabase), or None."""
    from cdc_flight.deploy.setup_file import PROVIDER_CA
    from cdc_flight.sources.postgres.ca import CAS

    name = PROVIDER_CA.get(provider)
    if name is None:
        return None
    pem = CAS[name][0]
    return pem() if callable(pem) else pem


def _source(answers_raw, org, tables, *, for_check):
    """The deploy file for this source, and its loaded form (the deploy's own validation)."""
    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import deploy_flights, origin
    from cdc_flight.deploy.setup_file import deploy_file_text

    answers = parse(answers_raw)
    toml = deploy_file_text(
        answers, org=org, package=origin.version(), tables=tables, for_check=for_check
    )
    return toml, deploy_flights.load_source_text(toml, {}, for_check=for_check)


def make_create_preflight(con, user, org):
    def create_preflight(source_id, draft):
        """Create the source's "Preflight" Flight from a provisional deploy file with no tables (the
        deploy's own create step for that one Flight), or update it when it's already there. Its
        report mode then reports on the publication's tables. Its id stays in cdc_deploy: no
        cdc_ops.flights row until start."""
        from cdc_flight.deploy import deploy_flights, origin

        _, src = _source(draft["answers"], org, (), for_check=True)
        if src.source != source_id:
            raise Refused("the draft is for another source")
        d = deploy_flights.desired(src, "preflight", {}, origin.version())
        md = deploy_flights.MD(con)
        named = [f for f in md.flights(owner_only=False) if f["flight_name"] == d.name]
        mine = [f for f in named if f["owner_name"] == user]
        if len(mine) != len(named):
            raise Refused(f"a Flight named {d.name} belongs to someone else")
        if mine:
            fields = ("source_code", "requirements_txt", "config", "secrets", "max_runtime_sec")
            md.update(mine[0]["flight_id"], d, fields)
            return mine[0]["flight_id"]
        md.create(d)
        made = [f for f in md.flights(owner_only=True) if f["flight_name"] == d.name]
        if len(made) != 1:
            raise Refused(f"the Flight {d.name} wasn't found after it was created")
        return made[0]["flight_id"]

    return create_preflight


def make_finalize(con, user, org):
    def finalize(source_id, draft, tables):
        """After a passing check: the deploy file with the publication's keyed tables, stored as a
        new draft revision (start takes the latest), and the Preflight Flight's config moved to
        those tables. Returns the new draft's sha256."""
        from cdc_flight.deploy import deploy_flights, origin

        toml, src = _source(draft["answers"], org, tables, for_check=False)
        flight = draft.get("preflight_flight_id")
        digest, _ = store.add_draft(
            con, source_id, user, answers=draft["answers"], toml=toml, ca_files={},
            script=draft["script"], checklist=draft["checklist"], preflight_flight_id=flight,
        )  # fmt: skip
        if flight:
            d = deploy_flights.desired(src, "preflight", {}, origin.version())
            deploy_flights.MD(con).update(flight, d, ("config",))
        return digest

    return finalize


def make_org_region(con):
    """The org's MotherDuck region, from md_user_info()'s `region` column, or None (no such
    column, or the read fails: the draft then keeps no region, as before)."""

    def org_region():
        try:
            cur = con.execute("SELECT * FROM md_user_info()")
            names = [d[0] for d in cur.description]
            row = cur.fetchone()
        except Exception:  # noqa: BLE001 - optional: a draft without it still works
            return None
        if row is None or "region" not in names:
            return None
        value = row[names.index("region")]
        return value if isinstance(value, str) else None

    return org_region


def deploy_steps(
    con, user, *, tls_probe, org, heartbeat_statement=None, publication_drop_statement=None,
    role_drop_statement=None, create_preflight=None, egress=None, run_id=None, source_id=None,
    slot_drop_statement=None, started=None, self_flight=None, heartbeat_job_unschedule=None,
):  # fmt: skip
    """`started`: the run's time.monotonic() at its start, for start's time_left. `self_flight`:
    this run's own Flight id, which bootstrap registers."""
    from cdc_flight.core.setup import egress as egress_table

    started = time.monotonic() if started is None else started

    return read_actions.Deploy(
        bootstrap=make_bootstrap(con, user, self_flight),
        secret_present=make_secret_present(con),
        create_preflight=create_preflight or make_create_preflight(con, user, org),
        finalize=make_finalize(con, user, org),
        generate=generate,
        provider_ca=provider_ca,
        run_report=make_run_report(con),
        delete_flight=make_delete_flight(con, user),
        registered=make_registered(con),
        egress=egress or egress_table.addresses,
        org_region=make_org_region(con),
        tls_probe=tls_probe,
        heartbeat_statement=heartbeat_statement,
        publication_drop_statement=publication_drop_statement,
        role_drop_statement=role_drop_statement,
        plan=make_plan(con),
        apply=make_apply(con, run_id, source_id, user),
        run_preflight=make_run_preflight(con, user),
        trigger_backfill=make_trigger_backfill(con, user),
        backfills_unconfirmed=make_backfills_unconfirmed(con),
        backfills_progress=make_backfills_progress(con),
        queue_backfills=make_queue_backfills(con, user),
        trigger_worker=make_trigger_worker(con, user),
        queue_requests=make_queue_requests(con),
        time_left=lambda: MAX_RUNTIME_S - RUNTIME_MARGIN_S - (time.monotonic() - started),
        mark_running=make_mark_running(con, user),
        slot_drop_statement=slot_drop_statement,
        heartbeat_job_unschedule=heartbeat_job_unschedule,
        delete_registry=make_delete_registry(con),
        delete_flight_named=make_delete_flight_named(con, user),
        drop_empty_store=make_drop_empty_store(con),
        drop_empty_mirror=make_drop_empty_mirror(con),
    )


# ---- start's deploy-side steps -----------------------------------------------------------------

# Every MotherDuck statement start sends itself, as one named constant each, listed in
# START_STATEMENTS with sample parameters, so a check against real MotherDuck can bind each one
# (the deploy's own statements are deploy_flights.MD's).
RUN_FLIGHT_SQL = (
    "SELECT run_number FROM MD_RUN_FLIGHT(flight_id := ?::UUID, "
    "config := map(?::VARCHAR[], ?::VARCHAR[]))"
)
RUN_STATUS_SQL = (
    "SELECT status::VARCHAR FROM MD_GET_FLIGHT_RUN(flight_id := ?::UUID, run_number := ?)"
)
RUN_LOG_SQL = (
    "SELECT line FROM MD_GET_FLIGHT_LOGS(flight_id := ?::UUID, run_number := ?) "
    "ORDER BY line_number DESC"
)
FLIGHT_OF_SQL = "SELECT flight_id FROM {ops}.main.flights WHERE source_id = ? AND command = ?"
# status's fail-safe, per table: started (a generation in backfill_status, or an apply_status row
# that isn't not_started) and recently run (a backfill_runs row in the last 30 minutes).
BACKFILL_SEEN_SQL = (
    "SELECT u.t, "
    "EXISTS (SELECT 1 FROM {ops}.main.apply_status a WHERE a.source_id = ? "
    "AND a.schema_name || '.' || a.table_name = u.t AND a.state IS DISTINCT FROM 'not_started') "
    "OR EXISTS (SELECT 1 FROM {ops}.main.backfill_status b WHERE b.source_id = ? "
    "AND b.table_name = u.t), "
    "EXISTS (SELECT 1 FROM {ops}.main.backfill_runs r WHERE r.source_id = ? "
    "AND r.table_name = u.t AND r.written_at >= current_timestamp - INTERVAL 30 MINUTE) "
    "FROM unnest(?::VARCHAR[]) AS u(t)"
)
SINCE_SQL = "SELECT current_timestamp - CAST(? AS TIMESTAMPTZ) >= INTERVAL 30 MINUTE"
# status's per-table progress, the Dive's rules (setupStatus's copied and latest, tableStatus's
# gen_run): copied = any generation published (or later replaced); mirrored = apply_status shows
# a replica (which of the two rebuild actions applies); the newest generation's
# state and chunks; that generation's newest run's status and failure reason. The reason is
# backfill_runs.detail, else error (an ops db from an older writer has no detail: RUNS_DETAIL_SQL).
BACKFILL_PROGRESS_SQL = (
    "WITH u AS (SELECT t FROM unnest(?::VARCHAR[]) AS u(t)), "
    "copied AS (SELECT DISTINCT table_name AS t FROM {ops}.main.backfill_status "
    "WHERE source_id = ? AND state IN ('published', 'replaced')), "
    "mirrored AS (SELECT DISTINCT schema_name || '.' || table_name AS t "
    "FROM {ops}.main.apply_status WHERE source_id = ? "
    "AND coalesce(state, 'not_started') <> 'not_started'), "
    "latest AS (SELECT table_name AS t, generation_id, state, chunks, chunks_total "
    "FROM {ops}.main.backfill_status WHERE source_id = ? AND table_name IS NOT NULL "
    "QUALIFY row_number() OVER (PARTITION BY table_name ORDER BY created_at DESC) = 1), "
    "gen_run AS (SELECT generation_id, status, {reason} AS reason FROM {ops}.main.backfill_runs "
    "WHERE source_id = ? "
    "QUALIFY row_number() OVER (PARTITION BY generation_id ORDER BY written_at DESC) = 1) "
    "SELECT u.t, c.t IS NOT NULL, l.state, l.chunks, l.chunks_total, r.status, r.reason, "
    "m.t IS NOT NULL "
    "FROM u LEFT JOIN copied c ON c.t = u.t LEFT JOIN latest l ON l.t = u.t "
    "LEFT JOIN mirrored m ON m.t = u.t "
    "LEFT JOIN gen_run r ON r.generation_id = l.generation_id"
)
RUNS_DETAIL_SQL = (
    "SELECT count(*) > 0 FROM duckdb_columns() WHERE database_name = ? "
    "AND schema_name = 'main' AND table_name = 'backfill_runs' AND column_name = 'detail'"
)
_SAMPLE_ID = "00000000-0000-0000-0000-000000000000"
START_STATEMENTS = {
    "run_flight": (RUN_FLIGHT_SQL, [_SAMPLE_ID, ["CDC_BACKFILL_TABLE"], ["public.t"]]),
    "run_status": (RUN_STATUS_SQL, [_SAMPLE_ID, 1]),
    "run_log": (RUN_LOG_SQL, [_SAMPLE_ID, 1]),
    "flight_of": (FLIGHT_OF_SQL, ["shop", "preflight"]),
    "backfill_seen": (BACKFILL_SEEN_SQL, ["shop", "shop", "shop", ["public.t"]]),
    "since": (SINCE_SQL, ["2026-12-11 00:00:00+00"]),
    "backfill_progress": (
        BACKFILL_PROGRESS_SQL.replace("{reason}", "coalesce(detail, error)"),
        [["public.t"], "shop", "shop", "shop", "shop"],
    ),
    "backfill_progress_old": (
        BACKFILL_PROGRESS_SQL.replace("{reason}", "error"),
        [["public.t"], "shop", "shop", "shop", "shop"],
    ),
    "runs_detail": (RUNS_DETAIL_SQL, ["cdc_ops"]),
}

# start's wait for the deployed Preflight Flight's run (a budget): inside the Flight's runtime,
# after the deploy.
START_PREFLIGHT_WAIT_S = 300
START_POLL_S = 10
# What start keeps back from the Flight's max_runtime for writing its result (time_left).
RUNTIME_MARGIN_S = 30


def _loaded(draft, *, held=False):
    """(the deploy file's text, its loaded source) for the draft: the real file, or with `held`
    its held copy (setup_file.hold_ingest: the ingest Flight's schedule off). The held copy is
    checked by parsing both: the loaded sources must differ only in ingest_enabled (and the text
    that carries it), or start refuses. The held text itself is what's planned, applied and saved."""
    import dataclasses

    from cdc_flight.deploy import deploy_flights
    from cdc_flight.deploy.setup_file import SetupFileError, hold_ingest

    ca_files = draft.get("ca_files") or {}
    real = deploy_flights.load_source_text(draft["toml"], ca_files)
    _this_release(real.package)
    if not held:
        return draft["toml"], real
    try:
        text = hold_ingest(draft["toml"])
    except SetupFileError as exc:
        raise Refused(str(exc)) from None
    src = deploy_flights.load_source_text(text, ca_files)
    same = dataclasses.replace(src, ingest_enabled=real.ingest_enabled, text=real.text)
    if src.ingest_enabled is not False or same != real:
        raise Refused("the held deploy file differs from the draft's beyond the ingest Flight")
    return text, src


def _this_release(package):
    """Refuse a draft another release made: run() would pin that release in the requirement while
    the stubs expect this one, so every Flight would refuse to start."""
    from cdc_flight.deploy import origin

    running = origin.version()
    if package != running:
        raise Refused(
            f"the draft was made for release {package}, and the \"Setup\" Flight runs {running}: "
            "run draft and check again, then start's dry run"
        )


def _source_matches(src, source_id):
    if src.source != source_id:
        raise Refused("the draft is for another source")


def make_plan(con, md=None):
    """`md`: the MD to plan over (default: deploy_flights.MD over `con`)."""

    def plan(source_id, draft, *, disable_ingest):
        """The deploy plan of the draft's file (with `disable_ingest`, its held copy: the ingest
        Flight created or kept with no schedule), with no file diff (its text names hosts): the
        digest, the steps as structured values, refusals, the one-line deploy-file status, the
        real file's ingest cron, the slot and the keyed tables."""
        from cdc_flight.deploy import baked_changes, deploy_flights, origin

        _, real = _loaded(draft)
        _, src = _loaded(draft, held=disable_ingest)
        _source_matches(src, source_id)
        # The slot preflight creates: the file's, else the Flights' default (config: CDC_SLOT);
        # setup's file names none.
        slot = src.slot or f"md_cdc_{source_id}"
        try:
            report = deploy_flights.run(
                md or deploy_flights.MD(con), src, origin.version(), apply=False, diff=False,
            )  # fmt: skip
        except SystemExit as exc:
            # The deploy's refusals (a missing Flights secret, another org, a deleted source)
            # are SystemExit: returned as a refusal, so the run is recorded like any other.
            return dict(
                digest=None, steps=[], refused=[str(exc)], deploy_file=None,
                ingest_cron=real.ingest_schedule, slot=slot, tables=list(src.tables),
            )  # fmt: skip
        steps = report.summary["plan"]
        refused = [line.split("REFUSE: ", 1)[1] for line in report.lines if "REFUSE: " in line]
        status = [ln.strip() for ln in report.lines if ln.strip().startswith("deploy file:")]
        return dict(
            digest=report.summary["digest"],
            steps=[
                dict(
                    command=x["command"],
                    action=x["action"],
                    fields=list(x.get("fields") or []),
                    changes=list(x.get("changes") or []),
                    # Not the new source's "set it before the first run": setup's check
                    # already ran a Flight with that secret.
                    warnings=[
                        w for w in x.get("warnings") or () if not baked_changes.is_create_warning(w)
                    ],
                )
                for x in steps
            ],  # fmt: skip
            refused=refused,
            deploy_file=status[0] if status else None,
            # The real file's cron: plan_lines show it "on after preflight" (never the held none).
            ingest_cron=real.ingest_schedule,
            slot=slot,
            tables=list(src.tables),
        )

    return plan


class _RecordingMD:
    """An MD for start's apply: each Flight's name is recorded before it's created, and its id
    after (D4), in this run's setup_runs row, so discard can find every Flight even if the apply
    stops before the registry write. It wraps one MD instance and passes everything else on."""

    def __init__(self, inner, note):
        self._inner, self._note = inner, note

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def create(self, d):
        self._note(d.name, None)
        self._inner.create(d)
        made = [f for f in self._inner.flights(owner_only=True) if f["flight_name"] == d.name]
        self._note(d.name, made[0]["flight_id"] if len(made) == 1 else None)


def make_apply(con, run_id, source_id_of_run, user, md=None):
    """`md`: the MD to apply over (default deploy_flights.MD over `con`)."""
    created = []

    def note(name, flight_id):
        for entry in created:
            if entry["name"] == name:
                entry["flight_id"] = flight_id
                break
        else:
            created.append(dict(name=name, flight_id=flight_id))
        # Its own row (the run id plus ":created"), so the run's final record, whatever it
        # says, never overwrites it: discard reads every start's created Flights from here.
        store.record_run(
            con, f"{run_id}:created", source_id_of_run, store.START_CREATED, False, {},
            dict(created=created), user,
        )  # fmt: skip

    def apply(source_id, draft, *, expect, disable_ingest):
        """Apply exactly the approved plan (its digest), as `cdc-flight-deploy flights --apply
        --expect` does: the file (the held copy with `disable_ingest`), then the registry. Both
        copies are saved as revisions; the held one says what it is. Returns the summary."""
        from cdc_flight.deploy import deploy_flights, origin

        _, src = _loaded(draft, held=disable_ingest)
        _source_matches(src, source_id)
        try:
            report = deploy_flights.run(
                _RecordingMD(md or deploy_flights.MD(con), note), src, origin.version(),
                apply=True, expect=expect, diff=False,
            )  # fmt: skip
        except SystemExit as exc:
            return dict(result="refused", detail=str(exc), created=list(created))
        return dict(report.summary, created=list(created))

    return apply


def _flight_of(con, source_id, command, user):
    """The registry's id for this source's Flight, only if MotherDuck still shows that id with the
    deployed name and this user as owner (as discard's delete checks): so start runs only a Flight
    it deployed itself. None otherwise."""
    from cdc_flight.core.runtime.flight_schedules import _get

    row = con.execute(FLIGHT_OF_SQL.format(ops=quoted(OPS)), [source_id, command]).fetchone()
    if not row:
        return None
    try:
        name, owner, _ = _get(con, row[0])
    except Exception:
        return None
    if name != f"cdc-{source_id}-{command}" or owner != user:
        return None
    return row[0]


def _run_and_read(con, flight_id, config, *, wait, poll, statuses):
    """Run a Flight with `config` and read its last JSON line whose status is in `statuses`. The
    MD run functions take the Flight's id and the run's number, not its run id."""
    keys, values = list(config), [config[k] for k in config]
    number = con.execute(RUN_FLIGHT_SQL, [flight_id, keys, values]).fetchone()[0]
    deadline = time.monotonic() + wait
    state = None
    while time.monotonic() < deadline:
        state = con.execute(RUN_STATUS_SQL, [flight_id, number]).fetchone()[0]
        # Terminal statuses only (RUN_TERMINAL); NULL and any other value count as running.
        if (state or "").removeprefix("RUN_STATUS_") in RUN_TERMINAL:
            break
        time.sleep(poll)
    else:
        return dict(status="still_running")
    for (line,) in con.execute(RUN_LOG_SQL, [flight_id, number]).fetchall():
        try:
            value = json.loads(line)
        except (TypeError, ValueError):
            continue
        if isinstance(value, dict) and value.get("status") in statuses:
            return value
    return dict(status="failed", run_state=state)


def make_run_preflight(con, user, *, wait=START_PREFLIGHT_WAIT_S, poll=START_POLL_S):
    budget = wait

    def run_preflight(source_id, wait=None):
        """Run the source's deployed Preflight Flight as deployed (it creates the slot and
        registers the source) and read its result line, waiting at most START_PREFLIGHT_WAIT_S
        (or `wait`, start's time left, if less). The run's slot wait is that wait less
        write_actions.SLOT_WAIT_MARGIN_S. `slot_created` is true when it got past its refusals: a refusal
        creates nothing; past that point the slot may exist. `waiting_for_primary` creates none
        either: a read replica's slot creation was cancelled before it finished."""
        flight = _flight_of(con, source_id, "preflight", user)
        if flight is None:
            return dict(
                status="failed", detail="no registered Preflight Flight", slot_created=False
            )
        limit = budget if wait is None else max(0, min(budget, wait))
        # A primary's preflight doesn't read the key.
        slot_wait = max(1, int(limit - write_actions.SLOT_WAIT_MARGIN_S))
        config = {"CDC_SLOT_WAIT_SECONDS": str(slot_wait)}
        result = _run_and_read(
            con, flight, config, wait=limit, poll=poll,
            statuses=("ready", "refused", "failed", "waiting_for_primary"),
        )  # fmt: skip
        created = result.get("status") not in ("refused", "waiting_for_primary")
        return dict(result, slot_created=created, slot_wait=slot_wait)

    return run_preflight


def make_trigger_backfill(con, user):
    def trigger_backfill(source_id, table, queue=()):
        """Start the backfill Flight for one table, with its lane's other tables as its queue; it
        re-triggers itself until published, then hands off to the next. Returns the run (flight
        id, run number), or None when it didn't start. A backfill Flight from before the queue
        key existed refuses the key (MD rejects an undeclared one): refused, naming that."""
        flight = _flight_of(con, source_id, "backfill", user)
        if flight is None:
            return None
        keys, values = ["CDC_BACKFILL_TABLE", "CDC_BACKFILL_QUEUE"], [table, ",".join(queue)]
        try:
            row = con.execute(RUN_FLIGHT_SQL, [flight, keys, values]).fetchone()
        except duckdb.InvalidInputException as exc:
            if "CDC_BACKFILL_QUEUE" in str(exc) and "not defined" in str(exc):
                raise Refused(
                    "the backfill Flight is from an older release; apply the deploy file again"
                ) from None
            raise
        return (flight, row[0]) if row and row[0] is not None else None

    return trigger_backfill


def make_backfills_unconfirmed(con):
    def backfills_unconfirmed(source_id, lanes, *, since=None):
        """Per lane, its current table (the first not started) when the lane is idle: no table
        of it has a backfill run in the last 30 minutes. None when `since` (start's done time)
        is under 30 minutes ago."""
        if since is not None and not con.execute(SINCE_SQL, [since]).fetchone()[0]:
            return None
        tables = [t for lane in lanes for t in lane]
        if not _attach(con, OPS):
            return [lane[0] for lane in lanes]
        sql = BACKFILL_SEEN_SQL.format(ops=quoted(OPS))
        rows = con.execute(sql, [source_id, source_id, source_id, tables]).fetchall()
        seen = {t: (bool(started), bool(recent)) for t, started, recent in rows}
        return lane_rule(lanes, seen)

    return backfills_unconfirmed


def make_backfills_progress(con):
    def backfills_progress(source_id, tables):
        """{table: {copied, state, chunks, chunks_total, run_status, error, mirrored}} for
        the tables with a generation (read_actions.backfill_states). Empty when cdc_ops isn't there."""
        if not _attach(con, OPS):
            return {}
        detail = con.execute(RUNS_DETAIL_SQL, [OPS]).fetchone()[0]
        reason = "coalesce(detail, error)" if detail else "error"
        sql = BACKFILL_PROGRESS_SQL.replace("{reason}", reason).format(ops=quoted(OPS))
        rows = con.execute(sql, [list(tables), *([source_id] * 4)]).fetchall()
        keys = ("copied", "state", "chunks", "chunks_total", "run_status", "error", "mirrored")
        return {t: dict(zip(keys, rest, strict=True)) for t, *rest in rows}

    return backfills_progress


def _queue_store(con, source_id):
    """The queue's store for a source setup deployed: its log database, and the mirror setup's
    deploy file implies. None when the log database isn't there."""
    from cdc_flight.core.backfill import queue
    from cdc_flight.core.runtime.config import DEFAULT_DATABASE

    if not _attach(con, DEFAULT_DATABASE):
        return None
    return queue.QueueStore(con, DEFAULT_DATABASE, source_id, f"{source_id}_mirror")


def make_queue_backfills(con, user):
    def queue_backfills(source_id, tables, batch_id):
        """Store a request for each of `tables` the queue has never held one for and that was
        never published, as one batch: (the tables now queued, those left alone because they
        were asked for or copied before, {table: why the queue refused it}). None when the
        source doesn't use the queue, so start runs its lanes."""
        from cdc_flight.core.backfill import queue

        store = _queue_store(con, source_id)
        if store is None or not queue.enabled(store):
            return None
        con.execute(f"CREATE DATABASE IF NOT EXISTS {quoted(f'{source_id}_mirror')}")
        _attach(con, f"{source_id}_mirror")
        queue.initialize(store)
        asked = queue.unasked(store, tables, published_only=True)
        left = [t for t in tables if t not in asked]
        outcomes = []
        if asked:
            outcomes = queue.enqueue(
                store,
                [queue.Ask(table) for table in asked],
                batch_id=batch_id,
                action="setup-start",
                actor=user,
                priority=queue.BATCH,
            )
        refused = {o.table: o.detail for o in outcomes if o.outcome == "refused"}
        return [t for t in asked if t not in refused], left, refused

    return queue_backfills


def make_trigger_worker(con, user):
    def trigger_worker(source_id):
        """Start one backfill run that claims the queue's next request; None when it didn't."""
        from cdc_flight.core.backfill import queue_spec

        flight = _flight_of(con, source_id, "backfill", user)
        if flight is None:
            return None
        config = queue_spec.WORKER_CONFIG
        row = con.execute(RUN_FLIGHT_SQL, [flight, list(config), list(config.values())]).fetchone()
        return (flight, row[0]) if row and row[0] is not None else None

    return trigger_worker


QUEUE_REQUESTS_SQL = (
    "SELECT schema_name||'.'||table_name,state,reason_code,reason "
    "FROM {m}backfill_requests QUALIFY row_number() OVER "
    "(PARTITION BY schema_name,table_name ORDER BY created_at DESC)=1"
)


HELD_TABLES_SQL = (
    "SELECT schema_name||'.'||table_name,held_reason FROM {s}tables WHERE held_reason IS NOT NULL"
)


def make_queue_requests(con):
    def queue_requests(source_id):
        """{table: (state, reason_code, reason)} of each table's newest rebuild request, and
        ("held", None, held_reason) for a held table that has none. None when the source
        doesn't use the queue."""
        from cdc_flight.core.backfill import queue

        store = _queue_store(con, source_id)
        if store is None or not _attach(con, f"{source_id}_mirror") or not queue.enabled(store):
            return None
        held = {t: ("held", None, why) for t, why in store.execute(HELD_TABLES_SQL).fetchall()}
        try:
            rows = store.execute(QUEUE_REQUESTS_SQL).fetchall()
        except duckdb.CatalogException:  # no request was ever stored
            rows = []
        return held | {table: tuple(rest) for table, *rest in rows}

    return queue_requests


def lane_rule(lanes, seen):
    """`seen`: table -> (started, run in the last 30 minutes). A lane's current table is flagged
    when no table of the lane has run lately (a queued table rightly starts late while its lane
    is busy)."""
    out = []
    for lane in lanes:
        current = next((t for t in lane if not seen.get(t, (False, False))[0]), None)
        if current is not None and not any(seen.get(t, (False, False))[1] for t in lane):
            out.append(current)
    return out


def make_mark_running(con, user):
    def mark_running(source_id, progress, registered=False):
        update = dict(stop="c_running", state="running", code=None, next_actor="owner",
                      progress=progress, registered=registered)  # fmt: skip
        write_public(con, source_id, update, user=user)

    return mark_running


# ---- discard after a failed start ---------------------------------------------------------------


def make_delete_flight_named(con, user):
    def delete_flight_named(name):
        """A Flight a failed start began to create but whose id wasn't recorded: deleted by name,
        only when exactly one Flight has that name and it's this user's."""
        from cdc_flight.deploy import deploy_flights

        named = [
            f for f in deploy_flights.MD(con).flights(owner_only=False) if f["flight_name"] == name
        ]
        if not named:
            return "missing"
        if len(named) != 1 or named[0]["owner_name"] != user:
            return "skipped:owner"
        return make_delete_flight(con, user)(named[0]["flight_id"], name)

    return delete_flight_named


def make_delete_registry(con):
    def delete_registry(source_id):
        """A failed start's registry rows for this source (the deploy writes them after its
        read-back). Returns how many there were."""
        if not _attach(con, OPS):
            return 0
        table = f"{quoted(OPS)}.main.flights"
        n = con.execute(f"SELECT count(*) FROM {table} WHERE source_id = ?", [source_id]).fetchone()
        con.execute(f"DELETE FROM {table} WHERE source_id = ?", [source_id])
        return n[0]

    return delete_registry


def make_drop_empty_store(con, database=None):
    """`database`: the change-log database (default cdc_internal)."""

    def drop_empty_store(source_id, *, dry_run):
        """The source's change-log schema, dropped only when its `source` table has no row (the
        store a preflight began but never registered), checked in the same transaction, and only
        that schema. Returns "absent", "kept: registered", "would drop" or "dropped"."""
        from cdc_flight.core.runtime.config import DEFAULT_DATABASE

        db = database or DEFAULT_DATABASE
        if not _attach(con, db):
            return "absent"
        schema = f"{quoted(db)}.{quoted(source_id)}"
        exists = con.execute(
            "SELECT count(*) FROM duckdb_schemas() WHERE database_name = ? AND schema_name = ?",
            [db, source_id],
        ).fetchone()[0]
        if not exists:
            return "absent"
        con.execute("BEGIN")
        try:
            has_table = con.execute(
                "SELECT count(*) FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? "
                "AND table_name = 'source'",
                [db, source_id],
            ).fetchone()[0]
            rows = (
                con.execute(f"SELECT count(*) FROM {schema}.source").fetchone()[0]
                if has_table
                else 0
            )
            if rows:
                con.execute("ROLLBACK")
                return "kept: registered"
            if dry_run:
                con.execute("ROLLBACK")
                return "would drop"
            con.execute(f"DROP SCHEMA {schema} CASCADE")
            con.execute("COMMIT")
            return "dropped"
        except Exception:
            con.execute("ROLLBACK")
            raise

    return drop_empty_store


def make_drop_empty_mirror(con):
    def drop_empty_mirror(source_id, *, dry_run):
        """The source's mirror database ({source}_mirror: setup's deploy file names none, and the
        apply Flight creates it on every run, idle or not), dropped only when it holds no table,
        view, sequence or macro (schemas don't count). Not in one transaction with the check: a
        database can't be dropped by a transaction that read it. discard has already deleted the
        source's Flights, so nothing writes to it between the two. A drop MotherDuck refuses (a
        share on the database, say) keeps it, so discard still finishes: otherwise every rerun
        would stop at the same drop. Returns "absent", "kept: not empty", "kept: <error type>",
        "would drop" or "dropped"."""
        name = f"{source_id}_mirror"
        if not _attach(con, name):
            return "absent"
        objects = con.execute(
            "SELECT (SELECT count(*) FROM duckdb_tables() WHERE database_name = $1) "
            "+ (SELECT count(*) FROM duckdb_views() WHERE database_name = $1 AND NOT internal) "
            "+ (SELECT count(*) FROM duckdb_sequences() WHERE database_name = $1) "
            "+ (SELECT count(*) FROM duckdb_functions() WHERE database_name = $1 AND NOT internal "
            "AND function_type IN ('macro', 'table_macro'))",
            [name],
        ).fetchone()[0]
        if objects:
            return "kept: not empty"
        if dry_run:
            return "would drop"
        try:
            con.execute(f"DROP DATABASE {quoted(name)}")
        except duckdb.Error as exc:
            logging.getLogger(__name__).warning("the mirror database wasn't dropped: %s", exc)
            return f"kept: {type(exc).__name__}"
        return "dropped"

    return drop_empty_mirror


# ---- previews, in cdc_deploy -----------------------------------------------------------------


def make_decide(con, inputs, run_id, actor):
    """A previewed action's `decide(decided)`: the dry run records its preview; the real run
    spends the named one if it still matches, else refuses."""
    table = f"{store.prefix()}setup_previews"

    def digest(decided):
        payload = dict(action=inputs.action, source_id=inputs.source_id, decision=decided)
        if inputs.action == "discard":
            payload["confirm"] = inputs.confirm
        return store.canonical(payload)

    def decide(decided):
        payload = digest(decided)
        hashed = store.hashlib.sha256(payload.encode()).hexdigest()
        if inputs.dry_run:
            con.execute(
                f"INSERT INTO {table} (id, source_id, action, inputs_hash, decided, created_at) "
                "VALUES (?, ?, ?, ?, ?, current_timestamp)",
                [run_id, inputs.source_id, inputs.action, hashed, payload],
            )
            return
        spent = con.execute(
            f"UPDATE {table} SET used_at = current_timestamp, used_by = ?, actor = ? "
            "WHERE id = ? AND action = ? AND source_id = ? AND inputs_hash = ? AND used_at IS NULL "
            f"AND created_at > current_timestamp - INTERVAL {PREVIEW_MINUTES} MINUTE",
            [run_id, actor, inputs.preview_id, inputs.action, inputs.source_id, hashed],
        ).fetchone()[0]
        if spent != 1:
            raise Refused(NO_PREVIEW)

    return decide


# ---- the public writes -----------------------------------------------------------------------


def setup_rows(con):
    """{source_id: body} from cdc_ops.setup."""
    if not _attach(con, OPS):
        return {}
    have = con.execute(
        "SELECT 1 FROM duckdb_tables() WHERE database_name = ? AND table_name = 'setup'", [OPS]
    ).fetchall()
    if not have:
        return {}
    rows = con.execute(f"SELECT source_id, body FROM {quoted(OPS)}.main.setup").fetchall()
    return {source: json.loads(body) for source, body in rows}


def write_public(con, source_id, update, *, user, clear=False):
    table = f"{quoted(OPS)}.main.setup"
    if clear:
        con.execute(f"DELETE FROM {table} WHERE source_id = ?", [source_id])
        return None
    previous = setup_rows(con).get(source_id)
    now = con.execute("SELECT CAST(current_timestamp AS VARCHAR)").fetchone()[0]
    defaults = dict(
        release=_release(), org_slug=None, secret_name=f"cdc_{source_id}_pg", next_actor="owner"
    )
    body = public.body({**defaults, **(previous or {})}, update, at=now)
    con.execute(
        f"INSERT OR REPLACE INTO {table} (source_id, body, updated_at, updated_by) "
        "VALUES (?, ?, current_timestamp, ?)",
        [source_id, json.dumps(body, sort_keys=True), user],
    )
    return body


def _release():
    from cdc_flight.deploy import origin

    version = origin.version()
    return version if public.RELEASE.fullmatch(version or "") else None


def write_audit(con, inputs, full, body, started_by):
    audit_inputs = public.audit_inputs(inputs.action, inputs.source_id, inputs.supplied)
    result = public.audit_result(
        full,
        stop=(body or {}).get("stop"),
        state=(body or {}).get("state"),
    )
    return ops.write_audit(
        con,
        None,
        inputs.source_id or "*",
        full["run_id"],
        inputs.action,
        audit_inputs,
        inputs.dry_run,
        json.dumps(result, sort_keys=True),
        database=OPS,
        started_by=started_by,
        request_id=inputs.request_id,
    )


# ---- the entry -------------------------------------------------------------------------------


class NoSuchFlight(Exception):
    """The run's own Flight id names no Flight this token can read."""


def _self_owner(con, environ):
    """The Setup Flight's owner, or None outside a Flight (no MOTHERDUCK_FLIGHT_ID). Inside one,
    a lookup that finds nothing refuses: never read as "no owner to check"."""
    flight = environ.get("MOTHERDUCK_FLIGHT_ID", "")
    if not flight:
        return None
    row = con.execute(
        "SELECT owner_name FROM MD_GET_FLIGHT(flight_id := ?::UUID)", [flight]
    ).fetchone()
    if row is None:
        raise NoSuchFlight()
    return row[0]


def _snapshot(con, run):
    """One CREATE SNAPSHOT of cdc_ops after the run's public writes, as action_base.finish does:
    the Dive reads results only through the share. Best effort."""
    try:
        con.execute(f"CREATE SNAPSHOT OF {quoted(OPS)}")
        run.step("snapshot", "ok")
    except Exception as exc:
        logger.warning("snapshot failed (%s)", type(exc).__name__)
        run.step("snapshot", "failed", error=type(exc).__name__)


def _act(con, ctx, inputs, environ, run_id, actor, org, user, held):
    """The action itself. `held` (a set) gains the source id once this run holds its lease, so
    main's finally releases it however the action ends: done, refused or raised."""
    if inputs.action == "bootstrap":
        try:
            owns = _self_owner(con, environ) in (None, user)
        except NoSuchFlight:
            raise Refused("this Setup Flight's own record can't be read; run it as its owner")
        return read_actions.bootstrap(ctx, inputs, org=org, owns_flight=owns)
    if not (_attach(con, DEPLOY) and _attach(con, OPS)):
        raise Refused("run bootstrap first: cdc_ops and cdc_deploy don't exist")
    store.ensure(con)
    if inputs.back_to and inputs.source_id not in setup_rows(con):
        raise Refused(f"no setup for {inputs.source_id}")
    if inputs.action in LEASED or inputs.back_to:
        if store.take_lease(con, inputs.source_id, run_id, LEASE_TTL_S):
            held.add(inputs.source_id)
        else:
            busy = dict(
                status="busy", action=inputs.action,
                detail="another setup run holds this source's lease",
            )  # fmt: skip
            return read_actions.Outcome(busy)
    decide = make_decide(con, inputs, run_id, actor)
    if inputs.action == "reach":
        current = (setup_rows(con).get(inputs.source_id) or {}).get("stop")
        return read_actions.reach(ctx, inputs, current_stop=current)
    if inputs.action == "check":
        return read_actions.check(ctx, inputs, decide=decide)
    if inputs.action == "status":
        return read_actions.status(ctx, inputs, rows=setup_rows(con))
    if inputs.action == "draft":
        return read_actions.draft(ctx, inputs, decide=decide)
    if inputs.action == "discard":
        return read_actions.discard(ctx, inputs, decide=decide)
    if inputs.action == "start":
        return write_actions.start(
            ctx, inputs, decide=decide, body=setup_rows(con).get(inputs.source_id)
        )
    raise Refused(f"{inputs.action} isn't available in this release")


def main(environ=None, *, adapter, create_preflight=None, egress=None):
    """Exit codes: 0 done, already, would or waiting; 2 refused; 3 busy; 1 failed.

    Order after the action: the full run record (cdc_deploy.setup_runs) first, since it's what
    names the current draft and the Preflight Flight; then the public body and the audit row; then
    one snapshot of cdc_ops. An exception after a side effect is recorded as status failed, with
    its type only."""
    started = time.monotonic()
    environ = os.environ if environ is None else environ
    run = Run()
    try:
        inputs = setup_inputs.parse(environ)
    except InputError as exc:
        # Refused before any connection: no audit row, so this line is its only record.
        action = environ.get("CDC_ACTION", "")
        out = envelope(
            dict(
                status="refused",
                action=action if action in setup_inputs.ACTIONS else None,
                detail=str(exc),
                run_id=run_id_from(environ, new=False),
            )
        )
        print(json.dumps(out))
        return EXIT["refused"]
    try:
        run_id = str(uuid.UUID(environ.get("MOTHERDUCK_FLIGHT_RUN_ID", "")))
    except ValueError:
        run_id = str(uuid.uuid4())
    con = duckdb.connect("md:")
    held = set()  # the source whose lease this run took, released in the finally
    try:
        con.execute("SET TimeZone='UTC'")
        user = con.execute("SELECT current_user").fetchone()[0]
        started_by = whois(con, environ, run)
        actor = f"flight:{user}" + (f" (started by {started_by})" if started_by else "")
        org = con.execute("SELECT org_name FROM md_user_info()").fetchone()[0]
        steps = deploy_steps(
            con, user, tls_probe=adapter.tls_probe,
            heartbeat_statement=adapter.heartbeat_statement,
            publication_drop_statement=adapter.publication_drop_statement,
            role_drop_statement=adapter.role_drop_statement, org=org,
            slot_drop_statement=adapter.slot_drop_statement,
            heartbeat_job_unschedule=adapter.heartbeat_job_unschedule,
            create_preflight=create_preflight, egress=egress, run_id=run_id,
            source_id=inputs.source_id, started=started,
            self_flight=environ.get("MOTHERDUCK_FLIGHT_ID") or None,
        )  # fmt: skip
        ctx = read_actions.Context(con, run_id, user, steps, LEASE_TTL_S)
        try:
            outcome = _act(con, ctx, inputs, environ, run_id, actor, org, user, held)
        except Refused as exc:
            outcome = read_actions.Outcome(
                dict(status="refused", action=inputs.action, detail=str(exc))
            )
        except Exception as exc:
            # Never a message: it can carry names. The run is recorded as failed, by type.
            logger.warning("setup action failed (%s)", type(exc).__name__)
            outcome = read_actions.Outcome(
                dict(status="failed", action=inputs.action, error=type(exc).__name__),
                dict(state="failed") if inputs.source_id in setup_rows(con) else None,
            )
        full = envelope(dict(outcome.full, run_id=run_id))
        if _exists(con, DEPLOY):
            store.ensure(con)
            store.record_run(
                con, run_id, inputs.source_id, inputs.action, inputs.dry_run,
                {k: environ.get(k, "") for k in inputs.supplied}, full, user,
            )  # fmt: skip
        body = None
        try:
            if inputs.source_id and (outcome.public is not None or outcome.clear):
                body = write_public(
                    con, inputs.source_id, outcome.public or {}, user=user, clear=outcome.clear
                )
        except Exception as exc:  # the run record stands; the public copy is refused or failed
            logger.warning("setup public write failed (%s)", type(exc).__name__)
        try:
            write_audit(con, inputs, full, body, started_by)
        except Exception as exc:  # the audit copy is best effort
            logger.warning("setup audit copy failed (%s)", type(exc).__name__)
        if _exists(con, OPS):
            _snapshot(con, run)
    finally:
        for source in held:
            store.release_lease(con, source, run_id)
        con.close()
    print(json.dumps(full, default=str))
    return EXIT.get(full["status"], 1)
