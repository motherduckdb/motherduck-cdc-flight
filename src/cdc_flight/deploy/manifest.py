"""A release's manifest: what a deploy of that release needs to know about it
(dev-docs/releases.md). Generated from code (`build`, `files`), committed once per release
under manifests/, read with `load`.

Every `cdc_flight` import is inside a function, on purpose: scripts/release_manifest.py loads
this file by path to describe whatever `cdc_flight` is importable, including releases that
predate this module.
"""

import dataclasses
import hashlib
import importlib
import json
from pathlib import Path

MANIFESTS = Path(__file__).resolve().parent / "manifests"
# The stub template and its bake lines that this manifest describes.
STUB_CONTRACT = 1


def _owner_fields(command):
    from cdc_flight.deploy import build_flight

    if command not in build_flight.ACTION_COMMANDS:
        return None
    module = importlib.import_module(f"cdc_flight.{build_flight.ACTION_COMMANDS[command]}")
    return sorted(f.name for f in dataclasses.fields(module.Owner))


def contract_file():
    """flights/actions.json beside the imported `cdc_flight`, in a checkout. A wheel doesn't
    ship it: checking one takes the file from the release's tag."""
    import cdc_flight

    return Path(cdc_flight.__file__).resolve().parents[2] / "flights" / "actions.json"


def _actions(path):
    """The action contract: each Flight's action names and their inputs."""
    text = Path(path).read_bytes()
    flights = json.loads(text)["flights"]
    return dict(
        sha256=hashlib.sha256(text).hexdigest(),
        flights={
            flight: {
                name: dict(required=a.get("required", []), optional=a.get("optional", []))
                for name, a in body["actions"].items()
            }
            for flight, body in flights.items()
        },
    )


def _bake(command):
    """The settings a stub of `command` may bake, each with the release's default and what it
    accepts: `values` (a closed set of choices) or `range` (inclusive bounds). A setting that
    is off unless set has a null default."""
    from cdc_flight.core.apply import deletes_mode, drop_mode
    from cdc_flight.core.runtime import run_logs
    from cdc_flight.deploy import build_flight

    try:  # releases before the queue and schema following have neither
        from cdc_flight.core.backfill import concurrency as slots
    except ImportError:
        slots = None
    try:
        from cdc_flight.core.apply import schema_policy as policy
    except ImportError:
        policy = None

    found = {}
    if command in drop_mode.COMMANDS:
        found["dropped_columns"] = dict(default=drop_mode.DEFAULT, values=list(drop_mode.MODES))
    if command in deletes_mode.COMMANDS:
        found["deletes"] = dict(default=deletes_mode.DEFAULT, values=list(deletes_mode.MODES))
    if slots and command in slots.COMMANDS:
        found["concurrency"] = dict(default=slots.DEFAULT, range=[slots.MINIMUM, slots.MAXIMUM])
    if policy and command in getattr(policy, "COMMANDS", ()):
        for setting in sorted(policy.DEFAULTS):
            found[setting] = dict(
                default=policy.DEFAULTS[setting], values=list(policy.MODES[setting])
            )
    found["logs_days"] = dict(
        default=run_logs.DEFAULT_DAYS, range=[run_logs.DAYS_MIN, run_logs.DAYS_MAX]
    )
    if command in build_flight.PG_COMMANDS:
        from cdc_flight.sources.postgres import ca as cas

        found["pg_ca"] = dict(default=None, values=sorted(cas.CAS))
        found["pg_ca_file"] = dict(default=None)
        found["ssh"] = dict(default=None)
    return found


def _command(command):
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
    from cdc_flight.deploy import build_flight, deploy_flights

    defaults = deploy_flights.DEFAULTS[command]
    return dict(
        entry=build_flight.ENTRY[command],
        config_keys=sorted(FLIGHT_CONFIG[command]),
        depends=list(deploy_flights.depends(command)),
        owner_fields=_owner_fields(command),
        defaults=dict(
            schedule=defaults.schedule,
            max_runtime_sec=defaults.max_runtime_sec,
            instance=defaults.instance,
        ),
        bake=_bake(command),
    )


def build(version, *, recognised=False, actions=None, contract=True):
    """The manifest of the imported release. A recognition record (`recognised`) keeps only
    what inspecting and upgrading from a release needs: its levels and action inputs."""
    from cdc_flight.core import kinds
    from cdc_flight.core.ops import releases
    from cdc_flight.deploy import deploy_flights

    order = list(deploy_flights.ORDER)
    body = dict(
        version=version,
        levels=dict(sorted(releases.STAMP.items())),
        log_readers=list(releases.LOG_READERS),
    )
    if contract:  # flights/actions.json is in a checkout, not in an install
        body["actions"] = _actions(actions or contract_file())
    if recognised:
        return body
    specs = {name: kinds.get(name) for name in (kinds.POSTGRES,)}
    body.update(
        stub_contract=STUB_CONTRACT,
        order=order,
        destructive=sorted(deploy_flights.DESTRUCTIVE),
        source_commands={k: sorted(s.deploy().source_commands) for k, s in specs.items()},
        kinds={k: sorted(s.commands) for k, s in specs.items()},
        extras={k: s.deploy().extra for k, s in specs.items()},
        commands={c: _command(c) for c in order},
    )
    return body


def files(version, *, recognised=False, actions=None):
    """{relative path: text} of the release's manifest folder."""
    from cdc_flight.deploy import build_flight

    body = build(version, recognised=recognised, actions=actions)
    found = {"manifest.json": json.dumps(body, indent=2, sort_keys=True) + "\n"}
    if not recognised:
        for command in body["order"]:
            found[f"charts/{command}.mmd"] = build_flight.chart(command)
    return found


def differences(folder, expected):
    """The paths where `folder` differs from `expected` (files())."""
    have = {
        p.relative_to(folder).as_posix(): p.read_text() for p in folder.rglob("*") if p.is_file()
    }
    return sorted(k for k in have.keys() | expected.keys() if have.get(k) != expected.get(k))


def load(version, root=MANIFESTS):
    """The committed manifest of a release (a recognition record has no `commands`), or None."""
    path = root / version / "manifest.json"
    return json.loads(path.read_text()) if path.is_file() else None


class UnknownRelease(ValueError):
    """An installed tool has no manifest for the pinned release, so it knows nothing about it."""


class UnknownRelease(ValueError):
    """An installed tool has no manifest for the pinned release, so it knows nothing about it."""


def facts(package):
    """What a deploy of `package` needs to know about it: a release's committed manifest when
    this tool is installed, else the running code's (a checkout deploy is of the commit it
    has checked out, so the running code is the pinned release)."""
    from cdc_flight.deploy import build_flight, origin

    if build_flight.released(package) and origin.checkout_root() is None:
        committed = load(package)
        if committed and "commands" in committed:
            return committed
        raise UnknownRelease(  # never describe it by this code instead
            f"this tool has no manifest for release {package}: run that release's tool, or a "
            "newer one"
        )
    return dict(build("running", contract=False), running=True)


def flight_chart(release, command):
    """The Flight Explainer chart a deploy of `release` (facts()) sets."""
    if release.get("running"):
        from cdc_flight.deploy import build_flight

        return build_flight.chart(command)
    return chart(release["version"], command)


def chart(version, command, root=MANIFESTS):
    """The committed Flight Explainer chart of `command` at release `version`."""
    return (root / version / "charts" / f"{command}.mmd").read_text()
