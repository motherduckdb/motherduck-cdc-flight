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
from cdc_flight.core.setup import public, read_actions, store

logger = logging.getLogger(__name__)

OPS = ops.DATABASE
DEPLOY = store.DATABASE
# The Flight's max_runtime_sec: the lease outlives a run by a minute.
MAX_RUNTIME_S = 600
LEASE_TTL_S = MAX_RUNTIME_S + 60
# check's wait for the Preflight Flight's report.
REPORT_WAIT_S = 420
REPORT_POLL_S = 10
LEASED = ("draft", "reach", "check", "discard")
# The heartbeat's DBA line (placeholder until the shared heartbeat line lands).
HEARTBEAT_LINE = "<the guarded block that removes this source's heartbeat rows>"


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


# ---- the deploy-side steps -------------------------------------------------------------------


def make_bootstrap(con):
    def bootstrap(visibility, org):
        from cdc_flight.deploy import deploy_dive

        created, already = [], []
        for database in (OPS, DEPLOY):
            (already if _attach(con, database) else created).append(database)
            if database in created:
                deploy_dive.create_database(con, database)
        deploy_dive.create_schema(con, OPS)
        store.ensure(con)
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
        return dict(created=created, already=already, share=url, dive_visibility=visibility)

    return bootstrap


def make_secret_present(con):
    def secret_present(name):
        return bool(
            con.execute("SELECT 1 FROM duckdb_secrets() WHERE name = ?", [name.lower()]).fetchall()
        )

    return secret_present


def make_registered(con):
    def registered(source_id):
        """A `source` row exists in the source's store (delete_source.source_row's table)."""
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
        row = con.execute(
            f"SELECT count(*) FROM {quoted(DEFAULT_DATABASE)}.{quoted(source_id)}.source "
            "WHERE id = 1"
        ).fetchone()
        return bool(row[0])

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
        back from the run's log. None if it hasn't finished within `wait`."""
        run = con.execute(
            "SELECT run_id FROM MD_RUN_FLIGHT(flight_id := ?::UUID, "
            "config := MAP {'CDC_CREATE_OBJECTS': 'report'})",
            [flight_id],
        ).fetchone()[0]
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            state = con.execute(
                "SELECT status::VARCHAR FROM MD_GET_FLIGHT_RUN(run_id := ?::UUID)", [str(run)]
            ).fetchone()[0]
            if state not in ("PENDING", "RUNNING", "QUEUED"):
                break
            time.sleep(poll)
        else:
            return None
        for (line,) in con.execute(
            "SELECT line FROM MD_GET_FLIGHT_LOGS(run_id := ?::UUID) ORDER BY 1 DESC", [str(run)]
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
    and the DBA script. A read replica's setup is manual for now (ValueError)."""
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
        digest, _ = store.add_draft(
            con, source_id, user, answers=draft["answers"], toml=toml, ca_files={},
            script=draft["script"], checklist=draft["checklist"],
        )  # fmt: skip
        flight = draft.get("preflight_flight_id")
        if flight:
            store.set_preflight_flight(con, source_id, digest, flight)
            d = deploy_flights.desired(src, "preflight", {}, origin.version())
            deploy_flights.MD(con).update(flight, d, ("config",))
        return digest

    return finalize


def deploy_steps(con, user, *, tls_probe, org, create_preflight=None, egress=None):
    from cdc_flight.core.setup import egress as egress_table

    return read_actions.Deploy(
        bootstrap=make_bootstrap(con),
        secret_present=make_secret_present(con),
        create_preflight=create_preflight or make_create_preflight(con, user, org),
        finalize=make_finalize(con, user, org),
        generate=generate,
        provider_ca=provider_ca,
        run_report=make_run_report(con),
        delete_flight=make_delete_flight(con, user),
        registered=make_registered(con),
        egress=egress or egress_table.addresses,
        tls_probe=tls_probe,
    )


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


def _self_owner(con, environ):
    flight = environ.get("MOTHERDUCK_FLIGHT_ID", "")
    if not flight:
        return None
    row = con.execute(
        "SELECT owner_name FROM MD_GET_FLIGHT(flight_id := ?::UUID)", [flight]
    ).fetchone()
    return row[0] if row else None


def main(environ=None, *, adapter, create_preflight=None, egress=None):
    """Exit codes: 0 done, already, would or waiting; 2 refused; 3 busy; 1 failed."""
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
    leased = False
    try:
        con.execute("SET TimeZone='UTC'")
        user = con.execute("SELECT current_user").fetchone()[0]
        started_by = whois(con, environ, run)
        actor = f"flight:{user}" + (f" (started by {started_by})" if started_by else "")
        org = con.execute("SELECT org_name FROM md_user_info()").fetchone()[0]
        steps = deploy_steps(
            con, user, tls_probe=adapter.tls_probe, org=org, create_preflight=create_preflight,
            egress=egress,
        )  # fmt: skip
        ctx = read_actions.Context(con, run_id, user, steps, LEASE_TTL_S)
        outcome = None
        try:
            if inputs.action == "bootstrap":
                owns = _self_owner(con, environ) in (None, user)
                outcome = read_actions.bootstrap(ctx, inputs, org=org, owns_flight=owns)
            else:
                if not (_attach(con, DEPLOY) and _attach(con, OPS)):
                    raise Refused("run bootstrap first: cdc_ops and cdc_deploy don't exist")
                store.ensure(con)
                if inputs.action in LEASED or inputs.back_to:
                    leased = store.take_lease(con, inputs.source_id, run_id, LEASE_TTL_S)
                    if not leased:
                        outcome = read_actions.Outcome(
                            dict(
                                status="busy",
                                action=inputs.action,
                                detail="another setup run holds this source's lease",
                            )  # fmt: skip
                        )
                if outcome is None:
                    decide = make_decide(con, inputs, run_id, actor)
                    if inputs.action == "reach":
                        outcome = read_actions.reach(ctx, inputs)
                    elif inputs.action == "check":
                        outcome = read_actions.check(ctx, inputs, decide=decide)
                    elif inputs.action == "status":
                        outcome = read_actions.status(ctx, inputs, rows=setup_rows(con))
                    elif inputs.action == "draft":
                        outcome = read_actions.draft(ctx, inputs, decide=decide)
                    elif inputs.action == "discard":
                        outcome = read_actions.discard(
                            ctx, inputs, decide=decide, heartbeat_line=HEARTBEAT_LINE
                        )
                    else:
                        raise Refused(f"{inputs.action} isn't available in this release")
        except Refused as exc:
            outcome = read_actions.Outcome(
                dict(status="refused", action=inputs.action, detail=str(exc))
            )
        full = dict(outcome.full, run_id=run_id)
        full.setdefault("next_steps", [])
        full.setdefault("observed", {})
        full.setdefault("table", None)
        full.setdefault("detail", "")
        body = None
        if inputs.source_id and (outcome.public is not None or outcome.clear):
            body = write_public(
                con, inputs.source_id, outcome.public or {}, user=user, clear=outcome.clear
            )
        if _exists(con, DEPLOY):
            store.record_run(
                con, run_id, inputs.source_id, inputs.action, inputs.dry_run,
                {k: environ.get(k, "") for k in inputs.supplied}, full, user,
            )  # fmt: skip
        try:
            write_audit(con, inputs, full, body, started_by)
        except Exception as exc:  # the audit copy is best effort
            logger.warning("setup audit copy failed (%s)", type(exc).__name__)
    finally:
        if leased:
            store.release_lease(con, inputs.source_id, run_id)
        con.close()
    print(json.dumps(full, default=str))
    return EXIT.get(full["status"], 1)
