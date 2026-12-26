"""CLI and Flight entrypoint. Secrets come from environment, never command arguments."""

import argparse
import json
import logging
import os
import re
import time
import uuid
from dataclasses import asdict, replace

import duckdb
import psycopg2
from psycopg2.extensions import parse_dsn

from cdc_flight import alert_rules
from cdc_flight.core import errors, kinds
from cdc_flight.core.backfill import lanes
from cdc_flight.core.log.ingest_common import NOT_SET_UP, NotSetUp
from cdc_flight.core.ops import ops
from cdc_flight.core.runtime import cpu, explain, flightlog, run_logs
from cdc_flight.core.runtime.chain import (
    ApplyChain,
    BackfillChain,
    ConfigError,
    after_backfill,
    after_ingest,
    blank_to_unset,
    emit,
    flag,
    hand_off,
    kick_notifier,
    notify_flight,
    run_flight,
)
from cdc_flight.core.runtime.config import (
    ApplyConfig,
    BackfillConfig,
    IngestConfig,
    identifier,
    quoted,
    required,
)
from cdc_flight.core.runtime.config import table_name as split_table
from cdc_flight.core.runtime.flightlog import Run


def process_age():
    """Seconds since this process started (Linux), or None."""
    try:
        with open("/proc/self/stat") as f:
            started = int(f.read().rsplit(")", 1)[1].split()[19])  # field 22, starttime
        with open("/proc/uptime") as f:
            uptime = float(f.read().split()[0])
        return uptime - started / os.sysconf("SC_CLK_TCK")
    except Exception:
        return None


def connect_timing(con, wall):
    """A run's `@flight-log timing connect` line (ingest, apply, backfill): the MotherDuck connect
    and attach, the process's age at that point (startup and imports before it), and the client
    settings its throughput depends on. Log-only; never raises."""
    try:
        threads, threshold = con.execute(
            "SELECT current_setting('threads'), current_setting('checkpoint_threshold')"
        ).fetchone()
    except Exception:
        threads = threshold = None
    flightlog.timing(
        "connect",
        wall=wall,
        age=process_age(),
        threads=threads,
        checkpoint_threshold=threshold,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command",
        choices=[
            "preflight",
            "ingest",
            "apply",
            "start-from-log",
            "backfill",
            "new-epoch",
            "compact",
            "table-action",
            "table-membership",
            "quarantine",
            "epoch",
            "delete-source",
            "setup",
        ],
    )
    parser.add_argument("--create-objects", action="store_true")
    parser.add_argument("--table", help="schema.table for start-from-log or backfill")
    parser.add_argument(
        "--abandon", action="store_true", help="backfill: abandon the active generation"
    )
    parser.add_argument(
        "--accept-incomplete",
        action="store_true",
        help="start-from-log on a table not observed empty: mirror only later changes",
    )
    parser.add_argument("--epoch", type=int, help="new-epoch: the epoch to begin")
    parser.add_argument("--reason", choices=["slot_lost", "skip"], help="new-epoch: why")
    parser.add_argument("--to-lsn", help="new-epoch --reason skip: the LSN to skip to (X/Y)")
    parser.add_argument("--owner", help="action Flights: the stub's owner settings (JSON)")
    parser.add_argument(
        "--dropped-columns",
        choices=["retire", "remove"],
        help="apply, table-action run by hand: the source's default for a column dropped at "
        "the source (a Flight's stub bakes the deploy file's instead)",
    )
    parser.add_argument(
        "--deletes",
        choices=["hard", "soft"],
        help="apply, backfill, table-action run by hand: the source's default for a source delete "
        "(a Flight's stub bakes the deploy file's instead)",
    )
    args = parser.parse_args()
    resolve_kind(args)
    if args.deletes:
        from cdc_flight.core.apply import deletes_mode

        deletes_mode.bake(args.deletes)  # refused if the stub baked another
    if args.dropped_columns:
        from cdc_flight.core.apply import drop_mode

        drop_mode.bake(args.dropped_columns)  # refused if the stub baked another
    if args.command == "table-action":
        return table_action_main(args)  # its config holds only the action's inputs
    if args.command == "table-membership":
        return table_membership_main(args)
    if args.command == "quarantine":
        return quarantine_main(args)
    if args.command == "epoch":
        return epoch_main(args)
    if args.command == "delete-source":
        return delete_source_main(args)
    if args.command == "setup":
        return setup_main()
    # Flights declare every key with a "" default; "" means unset.
    blank_to_unset()
    required()
    require_token()
    if args.command in ("apply", "start-from-log"):
        return apply_main(args)
    if args.command == "compact":
        return compact_main()
    if args.command == "backfill":
        return backfill_main(args)
    # Each command imports its own modules, before any I/O (tests/authority_scan.py
    # follows these imports for each command's authority).
    from cdc_flight.core.log.bootstrap import bootstrap_log
    from cdc_flight.core.log.ingest import observe_after_failure, run_once
    from cdc_flight.core.ops import ops_ingest
    from cdc_flight.core.runtime.runtime import open_log
    from cdc_flight.sources.postgres import ca as pg_ca
    from cdc_flight.sources.postgres import epoch
    from cdc_flight.sources.postgres.standby import WaitingForPrimary

    config = IngestConfig.from_env()
    try:
        chain = ApplyChain.from_env() if args.command == "ingest" else None
        notify = notify_flight() if args.command == "ingest" else ""
    except ConfigError as exc:
        raise SystemExit(str(exc)) from None
    try:
        parse_dsn(config.dsn)
    except psycopg2.ProgrammingError as exc:
        # A malformed DSN echoes itself in the message; report the type only.
        raise SystemExit(f"invalid PostgreSQL DSN ({type(exc).__name__})") from None
    # The source kind's adapter: preflight's and ingest's source reads (bootstrap, the run, the
    # slot observation after a failure). Built before the run's try, so every path has it.
    adapter = kinds.resolved().adapter()
    mode = create_objects_mode() if args.command == "preflight" else None
    if mode == REPORT:
        return preflight_report(config, adapter=adapter)
    if args.command == "preflight":
        with duckdb.connect("md:") as bootstrap:
            bootstrap.execute(f"CREATE DATABASE IF NOT EXISTS {quoted(config.database)}")
    connecting = time.perf_counter()
    con = duckdb.connect(f"md:{config.database}?attach_mode=single")
    if args.command == "ingest":
        connect_timing(con, time.perf_counter() - connecting)
    started, observed, run, info, slot, log = time.monotonic(), {}, None, None, None, None
    try:
        if args.command == "new-epoch":
            log = open_log(con, config)
            return new_epoch_main(args, log.config, log, epoch)
        run = Run()
        create = (args.create_objects or mode == "1") and args.command == "preflight"

        def prepare(fault):
            nonlocal log, config
            log, checked = bootstrap_log(
                con,
                config,
                adapter=adapter,
                create_objects=create,
                fault=fault,
                ops_database=OPS_DATABASE() if args.command == "preflight" else None,
            )
            config = log.config
            return checked

        try:
            if args.command == "preflight":
                # Bootstrap commits registration and ownership together. The graph's
                # register step reports that completed operation, without a second write.
                info = explain.preflight(run, prepare, lambda info: None)
            else:
                log = open_log(con, config)
                config = log.config
                # The release level this Flight reads (releases.LOG_READERS: format 3).
                from cdc_flight.core.ops.releases import record_release

                record_release(log.execute, "ingest", os.environ)
                slot = log.registered_slot()
                info = explain.step(run, "preflight", lambda: prepare(None))
        except psycopg2.ProgrammingError as exc:
            # A malformed DSN echoes itself in the message; report the type only.
            raise SystemExit(f"invalid PostgreSQL DSN ({type(exc).__name__})") from None
        if args.command == "preflight":
            print(json.dumps(dict(status="ready", source=config.source_id, warnings=info.warnings)))
        else:
            before = log.checkpoint()

            def ingest_once(config, log, **kw):
                return run_once(config, log, adapter=adapter, observe=observed, **kw)

            result, _ = explain.ingest(
                run,
                config,
                log,
                info,
                ingest_once,
                chain,
                lambda target, o: run_flight(con, target, o),
                after_ingest,
                before,
            )
            observed.update(
                status=result.status, transactions=result.transactions, chunks=result.chunks
            )
            print(json.dumps(asdict(result)))
    except WaitingForPrimary as exc:
        # A standby slot's bounded wait ran out: retryable, nothing
        # registered. Exit 3, as an action Flight's busy (action_base.EXIT), so the run
        # shows FAILED: someone must start the primary's heartbeat job.
        observed.update(status="waiting_for_primary")
        print(
            json.dumps(
                dict(status="waiting_for_primary", source=config.source_id, message=str(exc))
            )
        )
        raise SystemExit(3) from None
    except BaseException as exc:
        observed.update(
            status="failed", error=type(exc).__name__, step=run.failed_node if run else None
        )
        if args.command == "ingest" and log is not None:
            observe_after_failure(config, slot, observed, adapter=adapter)
        raise
    finally:
        try:
            if args.command == "ingest":
                observed["duration_s"] = round(time.monotonic() - started, 3)
                observed.update(pg_ca.fields())  # the run row's TLS (never a status upsert)
                if log is not None:
                    try:
                        position = log.unit_position()
                        # A concurrent later writer may have moved the store. Keep this
                        # run's own collected checkpoint, epoch and counts authoritative.
                        observed.update({key: position[key] for key in ops_ingest.UNIT_POSITION})
                    except Exception as exc:
                        logging.getLogger(__name__).warning(
                            "unit position read failed (%s)", type(exc).__name__
                        )
                ops_ingest.report_ingest(
                    con,
                    config,
                    observed,
                    remaining=config.runtime_seconds - (time.monotonic() - started),
                    database=OPS_DATABASE(),
                )
                reason = ingest_kick_reason(con, OPS_DATABASE(), config.source_id, observed, notify)
                if reason:
                    kick(
                        con,
                        notify,
                        reason,
                        config.runtime_seconds - (time.monotonic() - started),
                    )
            elif args.command == "preflight":
                # One id for the status row and the run's log lines.
                observed["run_id"] = observed.get("run_id") or uuid.uuid4().hex
                ops_ingest.report_preflight(
                    con,
                    config,
                    observed["run_id"],
                    observed.get("status") or "ready",
                    error=observed.get("error"),
                    warnings=info.warnings if info else (),
                    remaining=config.runtime_seconds - (time.monotonic() - started),
                    database=OPS_DATABASE(),
                )
        except Exception as exc:  # the status write never fails the run
            ops.status_write_failed(exc)
        finally:
            flush_logs(
                con,
                args.command,
                config,
                observed.get("run_id"),
                run_logs.result_of(
                    {"status": "ready" if args.command == "preflight" else None, **observed}
                ),
                started,
                slot=getattr(config, "slot", None) or None,
                epoch=observed.get("epoch"),
            )
            con.close()


# The Setup Flight's `check` runs the source's Preflight Flight with CDC_CREATE_OBJECTS=report: an
# existing key's new value, so a deployed Preflight Flight's config doesn't change.
REPORT = "report"


def create_objects_mode():
    """CDC_CREATE_OBJECTS: unset, "0" (the same as unset), "1" (create what's missing) or "report".
    Anything else is refused before any connection, so a typo never falls through to creating
    objects."""
    value = os.getenv("CDC_CREATE_OBJECTS")
    if value not in (None, "", "0", "1", REPORT):
        raise SystemExit('CDC_CREATE_OBJECTS must be blank, "0", "1" or "report"')
    return None if value in (None, "", "0") else value


def preflight_report(config, *, adapter):
    """Report mode (preflight.report): one JSON line to the run's own log, which only the owner
    reads, and nothing else. No MotherDuck connection: no store, no cdc_ops status or run-log
    row, so a source not yet set up stays out of every operations table (the alert view builds
    its sources from them)."""
    try:
        result = adapter.preflight(config, report=True)
    except errors.PreflightError as exc:
        result = dict(status="refused", ready=False, message=str(exc))
    except psycopg2.Error as exc:
        # A connection failure: its type only (libpq's text can name the host).
        result = dict(status="refused", ready=False, error=type(exc).__name__)
    print(json.dumps(result, default=str))


KICK_MARGIN_S = 15  # a kick is skipped with less of the run's budget left


def resolve_kind(args):
    """This Flight's source kind (core/kinds.py: the baked kind, else postgres), resolved once
    before any connection; and the modes the kind can't run refused there. Read-replica mode
    (heartbeat_writer external, from the action Flights' owner settings or the config) needs a
    kind with `standby`."""
    kind = kinds.resolved()
    writer = None
    if args.owner:
        try:
            writer = json.loads(args.owner).get("heartbeat_writer")
        except (ValueError, AttributeError):
            writer = None  # the action Flight refuses its malformed owner settings itself
    writer = writer or os.getenv("CDC_HEARTBEAT_WRITER") or "self"
    if writer == "external" and "standby" not in kind.capabilities:
        raise errors.SourceMismatch(f"read-replica mode isn't available for a {kind.label} source")
    return kind


def kick(con, target, reason, remaining):
    """Start the notifier after this run's transition (chain.kick_notifier), after the
    status report it alerts on. Best effort; skipped near the end of the budget."""
    if not target or remaining < KICK_MARGIN_S:
        return "skipped"
    return kick_notifier(target, lambda t, o: run_flight(con, t, o), reason)


def follow_renames(con, apply, database, source_id, run_id, remaining):
    """Ask the table-membership Flight to follow each rename this run decided on
    (Apply.follow_renames): its id from cdc_ops.flights, then one follow-rename run per table,
    recorded so the same hold isn't asked again. Best effort: no Flight, a failed lookup or
    start, or too little budget leaves the table held, and the next run asks again."""
    if not apply.follow_renames or remaining < KICK_MARGIN_S:
        return 0
    try:
        row = con.execute(
            f"SELECT flight_id FROM {quoted(database)}.main.flights WHERE source_id=? "
            "AND command='table-membership'",
            [source_id],
        ).fetchone()
    except Exception:
        return 0
    if not row or not row[0]:
        return 0
    started = 0
    for relation_id, detail in apply.follow_renames:
        try:
            run_flight(
                con,
                row[0],
                {"CDC_ACTION": "follow-rename", "CDC_RELATION_ID": str(relation_id)},
            )
        except Exception as exc:
            logging.getLogger(__name__).warning(
                "follow-rename start failed (%s)", type(exc).__name__
            )
            continue
        apply.record_follow_request(relation_id, detail, run_id)
        started += 1
    return started


# A Flight's run history, and the rows of it that are the run's own.
STREAK_RUNS = {"apply": ("apply_runs", "AND table_name IS NULL "), "ingest": ("ingest_runs", "")}


def failing_threshold(con, database, source_id, rule):
    """`rule`'s threshold for the source, as the alerts view reads it: the source's
    alert_settings row, else the '*' row, else the default. Read on its own: a failed read
    means the default, never a silenced kick."""
    try:
        t = f"{quoted(database)}.main.alert_settings"
        row = con.execute(
            f"SELECT coalesce((SELECT threshold FROM {t} WHERE source_id = ? AND rule = ?), "
            f"(SELECT threshold FROM {t} WHERE source_id = '*' AND rule = ?))",
            [source_id, rule, rule],
        ).fetchone()
        if row and row[0] is not None:
            return int(row[0])
    except Exception:
        pass
    return int(alert_rules.RULES[rule][1])


def failed_streak(con, database, source_id, command):
    """Did this failed run make the streak exactly as long as `<command>_failing`'s
    threshold: the newest that many non-busy runs failed, and the one before them (if any)
    didn't? So a persistent failure kicks once, at the run that raises the alert, not on
    every run after. Read only on a failed run, after its own row is written (best effort:
    unknown is no)."""
    table, own = STREAK_RUNS[command]
    runs = failing_threshold(con, database, source_id, f"{command}_failing")
    if runs < 1:
        return False
    try:
        statuses = [
            r[0]
            for r in con.execute(
                f"SELECT status FROM {quoted(database)}.main.{table} WHERE source_id = ? "
                f"{own}AND status <> 'busy' ORDER BY written_at DESC LIMIT ?",
                [source_id, runs + 1],
            ).fetchall()
        ]
    except Exception:
        return False
    newest, before = statuses[:runs], statuses[runs:]
    return len(newest) == runs and all(s == "failed" for s in newest) and before != ["failed"]


def ingest_kick_reason(con, database, source_id, observed, target):
    """Why ingest's run should start the notifier, or None: it found the slot newly lost, or
    it is the failed run that makes `ingest_failing` true. One kick a run."""
    if observed.get("slot_newly_bad"):
        return "slot_lost"
    if (
        target
        and observed.get("status") == "failed"
        and failed_streak(con, database, source_id, "ingest")
    ):
        return "ingest_failing"
    return None


def require_token():
    token = os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")
    if not token:
        raise SystemExit("MOTHERDUCK_TOKEN is required; browser login is disabled")
    os.environ["MOTHERDUCK_TOKEN"] = token


def table_action_main(args):
    """The table-action Flight. Owner settings come only from the
    stub's OWNER (--owner), never from config: a runner may override every key the
    Flight declares, and it declares only the action's inputs (action_flight.KEYS)."""
    from cdc_flight.core.actions import action_flight

    try:
        owner = action_flight.Owner.from_dict(json.loads(args.owner or "{}"))
    except (TypeError, ValueError):
        raise SystemExit("table-action needs valid owner settings (--owner)") from None
    require_token()
    raise SystemExit(action_flight.main(owner))


def table_membership_main(args):
    """The table-membership Flight: add or remove a table. Owner
    settings come only from the stub's OWNER, as for table-action; it is the one action
    Flight that holds the source's PostgreSQL secret (the variable OWNER names)."""
    from cdc_flight import membership_flight

    try:
        owner = membership_flight.Owner.from_dict(json.loads(args.owner or "{}"))
    except (TypeError, ValueError):
        raise SystemExit("table-membership needs valid owner settings (--owner)") from None
    require_token()
    adapter = kinds.resolved().adapter()  # the source kind's adapter: the table's source reads
    raise SystemExit(membership_flight.main(owner, adapter=adapter))


def quarantine_main(args):
    """The quarantine Flight: owner settings from the stub's OWNER."""
    from cdc_flight.core.actions import quarantine_flight

    try:
        owner = quarantine_flight.Owner.from_dict(json.loads(args.owner or "{}"))
    except (TypeError, ValueError):
        raise SystemExit("quarantine needs valid owner settings (--owner)") from None
    require_token()
    raise SystemExit(quarantine_flight.main(owner))


def epoch_main(args):
    """The epoch Flight: recover a lost slot or skip to an LSN. Owner
    settings come only from the stub's OWNER; the secret by the variable it names."""
    from cdc_flight import epoch_flight

    try:
        owner = epoch_flight.Owner.from_dict(json.loads(args.owner or "{}"))
    except (TypeError, ValueError):
        raise SystemExit("epoch needs valid owner settings (--owner)") from None
    require_token()
    raise SystemExit(epoch_flight.main(owner))


def delete_source_main(args):
    """The delete-source Flight. Owner settings come only from the
    stub's OWNER; the secret by the variable it names."""
    from cdc_flight import delete_source_flight

    try:
        owner = delete_source_flight.Owner.from_dict(json.loads(args.owner or "{}"))
    except (TypeError, ValueError):
        raise SystemExit("delete-source needs valid owner settings (--owner)") from None
    require_token()
    adapter = kinds.resolved().adapter()  # the source kind's adapter: the capture objects
    raise SystemExit(delete_source_flight.main(owner, adapter=adapter))


def setup_main():
    """The Setup Flight (one per org): every input is run config, checked before any connection;
    no OWNER, no PostgreSQL secret. `reach` reaches PostgreSQL through the adapter (a TLS probe
    with no login)."""
    from cdc_flight.deploy import setup_flight

    require_token()
    adapter = kinds.resolved().adapter()
    raise SystemExit(setup_flight.main(adapter=adapter))


def flush_logs(con, command, config, run_id, result, started, **tags):
    """The run logs (run_logs.py), last in the command's `finally`, before the
    connection closes: a no-op unless the stub baked logs on; never raises."""
    try:
        run_logs.flush(
            con,
            command=command,
            store=config.database,
            source_id=config.source_id,
            database=OPS_DATABASE(),
            run_id=run_id,
            result=result,
            remaining=config.runtime_seconds - (time.monotonic() - started),
            **tags,
        )
    except Exception as exc:  # the logs write never fails the run
        ops.status_write_failed(exc)


def OPS_DATABASE():  # noqa: N802
    """The operations status database (an owner setting): CDC_OPS_DATABASE."""
    return identifier(os.getenv("CDC_OPS_DATABASE") or ops.DATABASE)


def new_epoch_main(args, config, log, epoch):
    """Begin the next source epoch (see epoch.py). Every mirror then needs a resync."""

    if args.epoch is None or args.reason is None:
        raise SystemExit("new-epoch needs --epoch and --reason")
    to_lsn = None
    if args.reason == "skip":
        if not args.to_lsn or not re.fullmatch(r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}", args.to_lsn):
            raise SystemExit("--reason skip needs --to-lsn X/Y")
        high, low = args.to_lsn.split("/")
        to_lsn = int(high, 16) << 32 | int(low, 16)
        print(
            f"skipping WAL [{epoch.lsn_text(log.checkpoint())}, {args.to_lsn}): it is never ingested"
        )
    elif args.to_lsn:
        raise SystemExit("--to-lsn is only for --reason skip")
    else:
        print(
            f"creating slot {config.slot}_e{args.epoch} if needed: if this does not finish, "
            "retry the same command (or drop that slot), or it retains WAL"
        )
    try:
        # CDC_EPOCH names the epoch before or after the transition; neither must block it.
        log = type(log)(log.con, replace(config, epoch=None))
        result = epoch.begin_epoch(log.config, log, args.epoch, args.reason, to_lsn=to_lsn)
    except psycopg2.ProgrammingError as exc:
        raise SystemExit(f"invalid PostgreSQL DSN ({type(exc).__name__})") from None
    print(json.dumps(asdict(result)))
    if result.status != "busy":
        print(f"run ingest soon: slot {result.slot} retains WAL until ingest consumes it")


def member(table, config, key, what=None):
    """A table input: `schema.table`, and one of CDC_TABLES when that's set. Unset,
    the registry decides (start and start-from-log refuse an unregistered table)."""
    try:
        split_table(table)
    except ValueError:
        raise SystemExit(f'{key} must be a "schema.table" name') from None
    if table not in (config.tables or (table,)):
        raise SystemExit(f"{what or key} must be one of CDC_TABLES")


def apply_failed(results):
    """Apply exits 2 for a table that needs an operator; a held source table
    (source_missing) is reported only."""
    return any(r.status in ("needs_action", "needs_resync") for r in results)


def apply_stats(apply):
    """One apply run's counters for its log: page plans (fills, hits, batched failures),
    the schedule's rounds, the fold path per batch and the frame cache. Counts only."""
    return {
        "apply_stats": dict(
            plan=dict(apply.plan_stats),
            rounds=dict(apply.round_stats),
            fold=dict(apply.fold_stats),
            cache=dict(apply.cache_stats),
        )
    }


def apply_main(args):
    """Apply never connects to PostgreSQL. Each correctness-critical write
    transaction touches only the mirror database; retention pins are written to
    cdc_internal in separate transactions, so the change log stays attached
    read-write."""
    from cdc_flight.core.apply.apply_run import ApplyRun
    from cdc_flight.core.backfill import table_set
    from cdc_flight.core.ops import ops_apply
    from cdc_flight.core.ops.releases import record_release

    config = ApplyConfig.from_env()
    try:
        notify = notify_flight() if args.command == "apply" else ""
    except ConfigError as exc:
        raise SystemExit(str(exc)) from None
    if args.command == "start-from-log":
        member(args.table or "", config, "--table")  # before any connection
    with duckdb.connect("md:") as bootstrap:
        bootstrap.execute(f"CREATE DATABASE IF NOT EXISTS {quoted(config.mirror_database)}")
    clock, connecting = cpu.run_clock(), time.perf_counter()
    con = duckdb.connect(f"md:{config.mirror_database}?attach_mode=single")
    if args.command == "apply":
        connect_timing(con, time.perf_counter() - connecting)
    started, results, run_id, failure = time.monotonic(), None, uuid.uuid4().hex, {}
    run = apply = None
    idle = False  # a source preflight hasn't set up: nothing to apply, nothing to report
    try:
        run = Run()  # Flight Explainer lines; see src/cdc_flight/deploy/charts/apply.mmd

        def attach():
            con.execute(f"ATTACH IF NOT EXISTS 'md:{config.database}' AS {quoted(config.database)}")
            con.execute("SET TimeZone='UTC'")
            apply = ApplyRun(con, config)
            try:
                apply.initialize(deadline=started + config.runtime_seconds)
            except NotSetUp:
                if args.command != "apply":
                    raise
                return None  # the schedule starts at deploy, before preflight: idle
            record_release(apply.execute, "apply", os.environ)  # D5: inside a Flight only
            return apply

        apply = explain.step(run, "attach", attach)
        if apply is None:
            print(json.dumps(dict(status="idle", detail=NOT_SET_UP)))
            idle = True
        elif args.command == "start-from-log":
            generation = apply.start_from_log(args.table, accept_incomplete=args.accept_incomplete)
            print(json.dumps(dict(status="published", table=args.table, generation=generation)))
        else:
            results = explain.apply(
                run,
                lambda f: table_set.run(apply, f, run, run_id=run_id),
                config.mirror_database,
            )
            print(json.dumps([asdict(result) for result in results]))
            # The run's schedule and fold counters, values-free (no "status" key: never a
            # result line): plan fills/hits, rounds, fold paths, cache use.
            print(json.dumps(apply_stats(apply)))
            if apply_failed(results):
                raise SystemExit(2)
    except BaseException as exc:
        failure = dict(status="failed", error=type(exc).__name__, step=run and run.failed_node)
        if isinstance(exc, SystemExit) and exc.code == 2:
            failure = dict(status="needs_operator")  # held tables: reported, not a crash
        raise
    finally:
        try:
            if args.command == "apply" and not idle:
                ops_apply.report_apply(
                    con,
                    config,
                    run_id,
                    results or (),
                    **failure,
                    remaining=config.runtime_seconds - (time.monotonic() - started),
                    database=OPS_DATABASE(),
                    # The unit times this run's reads checked ("current as of").
                    times=apply.reader.commit_times if apply is not None else None,
                    schema_changes=apply.schema_changes if apply is not None else (),
                )
                left = config.runtime_seconds - (time.monotonic() - started)
                if apply is not None:
                    follow_renames(con, apply, OPS_DATABASE(), config.source_id, run_id, left)
                if apply is not None and apply.new_holds:
                    kick(con, notify, "held", left)
                elif (
                    failure.get("status") == "failed"
                    and notify
                    and failed_streak(con, OPS_DATABASE(), config.source_id, "apply")
                ):
                    kick(con, notify, "apply_failing", left)
        except Exception as exc:  # the status write never fails the run
            ops.status_write_failed(exc)
        finally:
            if args.command == "apply" and not idle:
                cpu.run_timing(clock, tables=len(results or ()))  # before the logs flush
            if not idle:
                flush_logs(
                    con,
                    args.command,
                    config,
                    run_id,
                    run_logs.result_of(
                        failure or {"status": "done"},
                        events=sum(r.events or 0 for r in results or ()),
                        tables=len(results or ()),
                    ),
                    started,
                    mirror=config.mirror_database,
                )
            con.close()


def compact_main():
    """Compaction reads and writes only cdc_internal: no PostgreSQL and no secret.
    Exits 2 when a published table has lost its pin (nothing more drops until it's
    fixed) and 3 when a drop would raise the floor past the ingest checkpoint; busy
    and capped runs exit 0, since the next run continues."""
    from cdc_flight.core.backfill.generation_spec import InvariantViolation
    from cdc_flight.core.log.compact import CompactConfig, run_compaction
    from cdc_flight.core.log.retention import FloorAboveCheckpoint
    from cdc_flight.core.ops import ops_compact

    try:
        config = CompactConfig.from_env()
    except ValueError as exc:
        raise SystemExit(f"invalid compaction config: {exc}") from None
    con = duckdb.connect(f"md:{config.database}?attach_mode=single")
    started, observed = time.monotonic(), {}
    try:
        con.execute("SET TimeZone='UTC'")
        run = Run()  # Flight Explainer lines; see src/cdc_flight/deploy/charts/compact.mmd
        try:
            result = run_compaction(
                config, con, on_event=explain.compaction_events(run), observe=observed
            )
        except NotSetUp:
            # The schedule starts at deploy, before preflight creates the store: nothing
            # to compact and nothing to report (no cdc_ops row for a source not set up).
            observed.clear()
            print(json.dumps(dict(status="idle", detail=NOT_SET_UP)))
            return
        except (FloorAboveCheckpoint, InvariantViolation) as exc:
            # An invariant broke: nothing was dropped or pruned past it, or a generation
            # expiry could not fail was left as it was (after the rest of the run). Exit 3,
            # distinct from held (2), so the run's status names it.
            explain.failed(run, exc)
            print(json.dumps(dict(status="invariant", error=type(exc).__name__)))
            raise SystemExit(3) from None
        except Exception as exc:
            explain.failed(run, exc)
            raise
        print(json.dumps(asdict(result)))
        if result.status == "held":
            raise SystemExit(2)
    finally:
        try:
            if "result" in observed:
                ops_compact.report_compaction(
                    con,
                    config,
                    observed["result"],
                    observed.get("as_of"),
                    observed.get("summary"),
                    remaining=config.runtime_seconds - (time.monotonic() - started),
                    database=OPS_DATABASE(),
                )
        except Exception as exc:  # the status write never fails the run
            ops.status_write_failed(exc)
        finally:
            if "result" in observed:  # not set up: nothing to report (as the status)
                outcome = observed["result"]
                flush_logs(
                    con,
                    "compact",
                    config,
                    getattr(outcome, "run_id", None),
                    run_logs.result_of({"status": getattr(outcome, "status", None)}),
                    started,
                )
            con.close()


def has_generation(backfill, table, since=""):
    """The table already has a backfill generation: a lane skips it. Setup's lanes (no `since`)
    count any generation. resync-all's lanes count only one created since the lane began that
    didn't fail or get abandoned: a table needing a resync always has its old generation, and
    one whose own resync failed after the lane began still needs this lane's. False when it
    can't tell (the handoff then goes ahead; a second backfill of an active generation resumes
    it)."""
    try:
        relation_id = backfill.registered(table, append_ok=True)[0]
        sql, params = "SELECT count(*) FROM {m}generations WHERE relation_id=?", [relation_id]
        if since:
            # created_at is the store's current_timestamp: MotherDuck's clock, the one
            # resync-all read CDC_BACKFILL_LANE_SINCE from.
            sql += " AND created_at >= ?::TIMESTAMPTZ AND state NOT IN ('failed','abandoned')"
            params.append(since)
        row = backfill.execute(sql, params).fetchone()
        return bool(row and row[0])
    except Exception:
        return False


def lane_record(con, config, chain):
    """resync-all's lane row (lanes.py) for lane_next: (ended(), record(outcome, next_table)),
    both best effort. None on setup's lanes (no CDC_BACKFILL_LANE_ID)."""
    if not chain.lane_id:
        return None
    at = (con, config.database, config.source_id, OPS_DATABASE(), chain.lane_id)
    return (
        lambda: lanes.lane_ended(*at),
        lambda outcome, table: lanes.record_handoff(*at, outcome, table),
    )


def handoff_failure(handed, failure, raised, table):
    """The exit code after the lane's handoff, and its result line. A handoff that failed to
    start the lane's next table, in a run that ended well otherwise, exits 3 with a
    `handoff_failed` line naming this table and the next one. The run's own report stays as it
    was: this table's backfill didn't fail, so it isn't reported or alerted as failed. The Setup
    Flight's status names the lane's next table after 30 minutes. A run that already failed or
    exited keeps its own exit."""
    if not handed or handed[0] != "handoff_failed" or failure or raised is not None:
        return None, None
    return 3, dict(status="handoff_failed", table=table, next_table=handed[1])


def lane_next(chain, managed, result, outcome, raised, abandon, con, source_stops, started,
              lane=None):  # fmt: skip
    """A lane's hand-off: exactly one per run, after its final outcome. None when there's no
    queue, the table's own chain re-triggered it (it continues the lane), the run abandoned, or it
    stopped for the whole source (`source_stops`) before its table had an outcome. A run killed
    at max runtime runs none of this: status's idle-lane rule is the backstop.

    resync-all's lanes (`chain.lane_id`; `lane`: (ended(), record(outcome, next_table))): a lane
    already marked stopped (its run sat unstarted past the idle rule, and a repeat of resync-all
    took its tables) hands nothing off; otherwise its row follows the hand-off, and its last table
    ends it `done`."""
    lane_run = bool(chain.lane_id and lane)
    if (not chain.queue and not lane_run) or managed is None or abandon:
        return None
    if outcome == "triggered":
        return None
    if result is None and isinstance(raised, source_stops):
        return None
    if lane_run and lane[0]():
        emit(event="lane_stopped", lane=chain.lane_id)
        return None
    if not chain.queue:
        lane[1]("empty", None)
        return None
    handed = hand_off(chain, managed, lambda target, o: run_flight(con, target, o), started)
    if lane_run:
        lane[1](*handed)
    return handed


def backfill_main(args):
    """One table per run. Flights pass inputs as config, so the table and the abandon
    flag also come from CDC_BACKFILL_TABLE and CDC_BACKFILL_ABANDON=1. Inside a Flight
    the run re-triggers itself (resume only) until the generation is published,
    failed or idle; see chain.after_backfill."""
    from cdc_flight.core.apply.apply import FenceLost as ApplyFenceLost
    from cdc_flight.core.backfill import table_set
    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.core.log.ingest_common import FenceLost
    from cdc_flight.core.log.retention_common import SourceDeleted
    from cdc_flight.core.ops import ops_apply
    from cdc_flight.core.ops.releases import record_release
    from cdc_flight.sources.postgres import ca as pg_ca
    from cdc_flight.sources.postgres.connect import query

    config = BackfillConfig.from_env()
    adapter = kinds.resolved().adapter()  # the source kind's adapter: backfill's source reads
    table = args.table or os.getenv("CDC_BACKFILL_TABLE", "")
    member(table, config, "--table" if args.table else "CDC_BACKFILL_TABLE", "backfill table")
    try:
        abandon = args.abandon or flag(os.environ, "CDC_BACKFILL_ABANDON", False)
        chain = BackfillChain.from_env(table)
        notify = notify_flight()
    except ConfigError as exc:
        raise SystemExit(str(exc)) from None
    with duckdb.connect("md:") as bootstrap:
        bootstrap.execute(f"CREATE DATABASE IF NOT EXISTS {quoted(config.mirror_database)}")
    clock, connecting = cpu.run_clock(), time.perf_counter()
    con = duckdb.connect(f"md:{config.mirror_database}?attach_mode=single")
    connect_timing(con, time.perf_counter() - connecting)
    started, totals, run_id, failure = time.monotonic(), {}, uuid.uuid4().hex, {}
    run, result, backfill = None, None, None
    # The lane's handoff (setup's start): the source's managed tables, this run's chain outcome
    # and any exception, read once in `finally` (lane_next).
    managed, outcome, raised = None, None, None
    try:
        try:
            con.execute(f"ATTACH IF NOT EXISTS 'md:{config.database}' AS {quoted(config.database)}")
            con.execute("SET TimeZone='UTC'")
            backfill = Backfill(con, config, adapter=adapter)
            # A new generation's types: "text" from the "Resync" action's CDC_TYPES.
            backfill.requested_types = os.getenv("CDC_BACKFILL_TYPES", "") or None
            if backfill.requested_types not in (None, "native", "text"):
                raise SystemExit("CDC_BACKFILL_TYPES must be native or text")
            backfill.initialize(deadline=started + config.runtime_seconds)
            record_release(backfill.execute, "backfill", os.environ)  # D5: Flight only
            if chain.queue:
                managed = {name for name, _ in table_set.registered(backfill)}
            if abandon:
                generation = backfill.abandon(table)
                print(json.dumps(dict(status="abandoned", table=table, generation=generation)))
                failure = dict(status="abandoned")
                return
            deadline = time.monotonic() + config.runtime_seconds
            run = Run()  # Flight Explainer lines; see src/cdc_flight/deploy/charts/backfill.mmd
            gen = backfill.active(backfill.registered(table, append_ok=True)[0])
            total = None
            if gen is None and chain.start or gen and explain.resume_point(gen) == "scan":
                total = explain.estimate_chunks(backfill.pg, table, config.chunk_rows, query)
            schema, name = split_table(table)
            result = explain.backfill(
                run,
                gen,
                total,
                f"{config.mirror_database}.{schema}.{name}",
                lambda fault: backfill.run_table(
                    table, run_id=run_id, deadline=deadline, start=chain.start, fault=fault
                ),
                start=chain.start,
            )
            if total is not None and result.generation:
                totals[result.generation] = total
            # `fold`: catch-up batches by path ("sql", "fallback:<reason>").
            print(json.dumps(dict(asdict(result), fold=backfill.fold_stats)))
            if result.status == "busy":
                print(
                    json.dumps(
                        dict(
                            status="busy",
                            table=table,
                            detail="another run or an unexpired lease holds this generation; "
                            "its chain continues, or rerun with CDC_BACKFILL_START=0 after "
                            "the lease expires"
                            if result.generation
                            # No generation: the retention guard or the mirror stayed busy at
                            # start (the result's detail says which).
                            else (
                                result.detail or "the retention guard stayed busy; nothing started"
                            )
                            + ", so rerun with CDC_BACKFILL_START=1",
                        )
                    )
                )
            # The ingest checkpoint, so waiting on a draining ingest isn't a stall.
            ingest_lsn = backfill.source_position()[1]
        finally:
            # run_table released the generation lease; close the snapshot source
            # before the next run can start.
            if backfill is not None:
                backfill.close()
        if result.status in ("failed", "refused"):
            explain.backfill_outcome(run, result, "stopped", {})
            raise SystemExit(2)
        launched = {}
        outcome, counts = after_backfill(
            result,
            chain,
            explain.traced_trigger(
                run, "retrigger", "backfill", lambda target, o: run_flight(con, target, o), launched
            ),
            ingest_lsn=ingest_lsn,
        )
        explain.backfill_outcome(run, result, outcome, launched)
        if outcome in ("stalled", "waiting", "trigger_failed"):
            detail = {
                "stalled": "neither the generation nor ingest moved; check ingest",
                "waiting": "ingest moved but the generation did not; check apply leases "
                "and this table's key checks",
                "trigger_failed": "the re-trigger failed",
            }[outcome]
            print(
                json.dumps(
                    dict(
                        status="retrigger_failed" if outcome == "trigger_failed" else "stalled",
                        bound=outcome,
                        detail=detail,
                        table=table,
                        generation=result.generation,
                        last_status=result.status,
                        **counts,
                    )
                )
            )
            raise SystemExit(3)
    except BaseException as exc:
        raised = exc
        failure = dict(status="failed", error=type(exc).__name__, step=run and run.failed_node)
        raise
    finally:
        # Stopped for the whole source before the table had an outcome (deleted or deleting,
        # another store or kind, a lost fence, refused config): the lane stops too.
        source_stops = (SystemExit, ConfigError, errors.SourceMismatch, SourceDeleted, FenceLost,
                        ApplyFenceLost)  # fmt: skip
        handed = lane_next(
            chain, managed, result, outcome, raised, abandon, con, source_stops,
            lambda t: has_generation(backfill, t, chain.lane_since),
            lane_record(con, config, chain),
        )  # fmt: skip
        handoff_exit, handoff_line = handoff_failure(handed, failure, raised, table)
        if handoff_line:
            print(json.dumps(handoff_line))
        try:
            ops_apply.report_backfill(
                con,
                config,
                run_id,
                totals=totals,
                table=table,
                generation=result.generation if result else None,
                **(failure or dict(status=result.status if result else "done")),
                remaining=config.runtime_seconds - (time.monotonic() - started),
                database=OPS_DATABASE(),
                tls=pg_ca.fields(),
                fold=backfill.fold_stats if backfill is not None else None,
                detail=(result.detail or None) if result else None,
            )
            # A failed backfill run never re-triggers (chain.after_backfill): the chain gave
            # up, the transition backfill_failed alerts on.
            if failure.get("status") == "failed":
                kick(
                    con,
                    notify,
                    "backfill_failed",
                    config.runtime_seconds - (time.monotonic() - started),
                )
        except Exception as exc:  # the status write never fails the run
            ops.status_write_failed(exc)
        finally:
            cpu.run_timing(clock)  # before the logs flush
            flush_logs(
                con,
                "backfill",
                config,
                run_id,
                run_logs.result_of(
                    failure or dict(status=result.status if result else "done"),
                    table=table,
                    generation=result.generation if result else None,
                ),
                started,
                mirror=config.mirror_database,
            )
            con.close()
    if handoff_exit:
        raise SystemExit(handoff_exit)


if __name__ == "__main__":
    main()
