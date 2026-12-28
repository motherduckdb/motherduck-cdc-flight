"""`cdc-flight-deploy upgrade`: preview an upgrade of an installation; `--apply` the previewed
plan, `--resume` an upgrade that stopped, or `--abandon` it. Exit 0 complete or finished, 2
blocked or a conflict, 3 something couldn't be determined, 1 usage or an error.

It prints no value of the installation file but the source ids, and no path: the commands it
spells take `<installation file>`."""

import json
from pathlib import Path

from cdc_flight.core.ops import doctor_cli
from cdc_flight.deploy import (
    deploy_flights,
    deploy_store,
    installation_file,
    installation_identity,
    installation_plan,
    origin,
    upgrade_apply,
    upgrade_components,
)
from cdc_flight.deploy import journal as jn

COMMAND = "cdc-flight-deploy upgrade <installation file>"


def commands(upgrade_id, digest):
    """What to run about an unfinished upgrade."""
    return [
        f"  resume:  {COMMAND} --resume {upgrade_id} --expect {digest}",
        f"  abandon: {COMMAND} --abandon {upgrade_id}",
    ]


def upgrade_lines(found):
    for one in found:
        held = (
            "no process is working on it"
            if one["released"]
            else "a process may be working on it, or one ended without saying so"
        )
        yield f"Unfinished upgrade {one['id']} to {one['target']}: {', '.join(one['covers'])}."
        yield f"  done so far: {'; '.join(one['done']) or 'nothing confirmed'} ({held})"
        yield "  a source it left part way can show as blocked above: resume, don't deploy it by hand"
        yield from commands(one["id"], one["digest"])


def preview(con, described, version, as_json):
    """The plan and the unfinished upgrades; returns the exit code."""
    out = installation_plan.plan(con, described, version)
    code, unread = installation_plan.exit_code(out), None
    try:
        out["upgrades"] = upgrade_apply.unfinished(con)
    except Exception as exc:  # the type only: a message can name a connection
        out["upgrades"] = None
        reason = f"couldn't read the upgrade journal ({type(exc).__name__})"
        if isinstance(exc, jn.Refused):
            reason = upgrade_apply.refusal(exc).reason
        unread, code = f"Unfinished upgrades: unknown: {reason}.", code or 3
    if as_json:
        print(json.dumps(out))
        return code
    print(installation_plan.as_text(out))
    for line in [unread] if unread else upgrade_lines(out["upgrades"]):
        print(line)
    return code


def _say(line):
    print(line, flush=True)


def _databases(described):
    return dict(database=described.database, ops_database=described.ops_database)


def _watching(journal, upgrade_id):
    """Say why nothing happens for a while: a claim nobody released is watched first."""
    try:
        found_ones = journal.unfinished() if journal.exists() else []
    except jn.Refused:
        return  # the step that follows gives the reason
    for found, _, released in found_ones:
        if found == upgrade_id and not released:
            _say(
                f"upgrade {upgrade_id}: its last process didn't say it had ended; waiting "
                f"{jn.TTL_S} s to see that nothing is working on it"
            )


def _finished(journal, described, upgrade_id):
    """Say that it finished, and which override entries are now in the way: the upgrade saved
    those sources' files."""
    _say(f"upgrade {upgrade_id}: finished")
    for name in journal.upgrade(upgrade_id)["approvals"]:
        source = name.removeprefix("source:")
        if source != name and source in described.overrides:
            _say(
                f"source {source}: its deploy file is saved now: remove its [source.{source}] "
                "entry from the installation file"
            )


def _apply(con, journal, described, args):
    version = origin.version()
    plan, components = upgrade_components.build(con, described, version, say=_say)
    databases = _databases(described)
    upgrade_id = upgrade_apply.apply(
        journal, plan, components, expect=args.expect, databases=databases, say=_say
    )
    if upgrade_id is None:
        _say("Nothing to upgrade. Nothing was written.")
    else:
        _finished(journal, described, upgrade_id)


def _resume(con, journal, described, args):
    identity = installation_identity.check(con, described)
    env = upgrade_components.Env(
        deploy_flights.MD(con), deploy_store.Store(con), described, say=_say
    )
    _watching(journal, args.resume)
    upgrade_apply.resume(
        journal,
        args.resume,
        lambda approvals: upgrade_components.rebuild(env, approvals),
        expect=args.expect,
        identity=identity,
        databases=_databases(described),
        target=origin.version(),
        say=_say,
    )
    _finished(journal, described, args.resume)


def _abandon(con, journal, described, args):
    installation_identity.check(con, described)
    _watching(journal, args.abandon)
    done = upgrade_apply.abandon(journal, args.abandon)
    _say(f"upgrade {args.abandon}: abandoned.")
    _say("Nothing was undone, so the installation may be partly upgraded.")
    found = "; ".join(upgrade_apply.confirmed(done)) or "nothing"
    _say(f"Confirmed done before it was abandoned: {found}.")
    _say("A write that was under way may also have arrived.")
    _say("A source left part way can show as blocked in the preview: upgrade that one by hand")
    _say("(docs/upgrading.md). One that shows as an update is finished by a new --apply.")
    _say(f"See what is left to do: {COMMAND}")


def _stopped(journal, exc):
    """Print a stop, with the commands for the upgrade it is about while that one is open."""
    _say(f"upgrade: {exc.reason}")
    if exc.upgrade_id is None:
        return
    try:
        row = journal.upgrade(exc.upgrade_id) if journal.exists() else None
    except Exception:  # the stop is what matters; the preview lists it
        return
    if row and row["state"] == "open":
        for line in commands(exc.upgrade_id, row["digest"]):
            _say(line)


def _parser():
    parser = doctor_cli.Parser(  # a usage error is exit 1: 2 means blocked
        prog="cdc-flight-deploy upgrade",
        description="Preview, apply or finish an upgrade of an installation to this release, or "
        "abandon an unfinished one. Without --apply, --resume or --abandon it changes nothing.",
    )
    parser.add_argument("file", type=Path, help="the installation file (TOML)")
    act = parser.add_mutually_exclusive_group()
    act.add_argument(
        "--apply", action="store_true", help="carry out the previewed plan (needs --expect)"
    )
    act.add_argument("--resume", metavar="ID", help="finish an approved upgrade (needs --expect)")
    act.add_argument("--abandon", metavar="ID", help="close an unfinished upgrade: undoes nothing")
    parser.add_argument("--expect", metavar="DIGEST", help="the digest the preview printed")
    parser.add_argument("--json", action="store_true", help="print the preview as JSON")
    return parser


def main(argv=None):
    parser = _parser()
    args = parser.parse_args(argv)
    needs = args.apply or args.resume is not None
    if needs and not args.expect:
        parser.error("--apply and --resume need --expect, the digest the preview printed")
    if args.expect and not needs:
        parser.error("--expect goes with --apply or --resume")
    writes = needs or args.abandon is not None
    if writes and args.json:
        parser.error("--json is for the preview")
    if origin.checkout_root() is not None:
        raise SystemExit("upgrade: run it from an installed release, not a checkout")
    try:
        described = installation_file.load(args.file)
    except installation_file.DescriptorError as exc:
        raise SystemExit(f"upgrade: {exc}") from None
    doctor_cli.require_token()
    try:
        con = doctor_cli.connect(described.database, described.ops_database)
    except Exception as exc:
        raise SystemExit(
            f"upgrade: could not open the status database ({type(exc).__name__})"
        ) from None
    journal = None
    try:
        if not writes:
            return preview(con, described, origin.version(), args.json)
        journal = jn.Journal(con)
        act = _apply if args.apply else _resume if args.resume is not None else _abandon
        act(con, journal, described, args)
        return 0
    except upgrade_apply.Stop as exc:
        _stopped(journal, exc)
        return exc.code
    except installation_identity.IdentityError as exc:
        raise SystemExit(f"upgrade: {exc}") from None
    except KeyboardInterrupt:
        after = ": the preview shows any unfinished upgrade" if writes else ""
        raise SystemExit(f"upgrade: interrupted{after}") from None
    except Exception as exc:  # the type only: a message can name a connection
        what = "plan" if not writes else "run"
        after = ": the preview shows any unfinished upgrade" if writes else ""
        raise SystemExit(f"upgrade: could not {what} ({type(exc).__name__}){after}") from None
    finally:
        con.close()
