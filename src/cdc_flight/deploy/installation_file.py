"""The installation descriptor: the owner-local TOML file that selects what one installation
is (dev-docs/installation.md). Parsing is pure: no network, and no file but the descriptor.

The descriptor holds names, paths and secret references, never credential values. Nothing
in it but source ids is repeated in an error: a message names the key, not its value."""

import dataclasses
import re
import tomllib
from pathlib import Path

from cdc_flight.core.runtime.config import DEFAULT_DATABASE, identifier
from cdc_flight.core.setup.answers import REGION, VISIBILITIES
from cdc_flight.deploy.deploy_flights import PRIVATE_KEY_MARKS, SECRET_LIKE, TOKEN_LIKE

# What the owner says about an optional component. UNSPECIFIED (its table is omitted) says
# nothing; ABSENT says there is none. Neither mode, nor INSPECT_ONLY, is ever changed.
UNSPECIFIED, ABSENT, INSPECT_ONLY, MANAGED = "unspecified", "absent", "inspect-only", "managed"
MODES = (ABSENT, INSPECT_ONLY, MANAGED)
OPTIONAL = {
    "setup": ("visibility",),
    "notifier": ("file",),
    "dive": ("title", "share", "remove_buttons"),
}
# The action Flights the Dive has a button for (deploy_dive.FLIGHT_KINDS).
ACTIONS = ("table-action", "table-membership", "quarantine", "epoch", "delete-source")
# What a managed component can't be planned without.
REQUIRED_WHEN_MANAGED = {"setup": (), "notifier": ("file",), "dive": ("title", "share")}
KEYS = ("org", "region", "owner", "database", "ops_database", "sources")


class DescriptorError(ValueError):
    """The descriptor (printed as the installation file) is invalid."""


# Where this release's source commands record a source, whatever ops_database names.
SOURCE_OPS_DATABASE = "cdc_ops"


def source_ops_refusal(installation):
    """(why, what to do) when the file's sources can't be looked at, or upgraded, because it
    names another operations database than the one source commands record in; else None."""
    if installation.ops_database == SOURCE_OPS_DATABASE:
        return None
    return (
        f"this release's source commands record in {SOURCE_OPS_DATABASE} only, and the "
        "installation file names another operations database",
        "remove ops_database from [installation]",
    )


@dataclasses.dataclass(frozen=True)
class Component:
    """An optional component. The inputs are private: kept out of repr."""

    mode: str = UNSPECIFIED
    visibility: str | None = None
    file: Path | None = dataclasses.field(default=None, repr=False)
    title: str | None = dataclasses.field(default=None, repr=False)
    share: str | None = dataclasses.field(default=None, repr=False)
    # The Dive's action buttons an upgrade may remove, as "source:command".
    remove_buttons: tuple = ()


@dataclasses.dataclass(frozen=True)
class Installation:
    org: str
    owner: str
    sources: tuple
    region: str | None = None
    database: str = DEFAULT_DATABASE
    ops_database: str = "cdc_ops"
    # {source id: a source TOML to use when there is no stored revision}
    overrides: dict = dataclasses.field(default_factory=dict, repr=False)
    setup: Component = Component()
    notifier: Component = Component()
    dive: Component = Component()


def load(path):
    """The validated descriptor at `path`. Its relative paths are relative to its directory."""
    path = Path(path)
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise DescriptorError(
            f"could not read the installation file ({type(exc).__name__})"
        ) from None
    return load_text(text, path.resolve().parent)


def load_text(text, base):
    for n, line in enumerate(text.splitlines(), 1):
        if (
            SECRET_LIKE.search(line)
            or TOKEN_LIKE.search(line)
            or any(mark in line for mark in PRIVATE_KEY_MARKS)
        ):
            raise DescriptorError(
                f"line {n} looks like a credential (comments too): the installation file holds secret "
                "names only, never values"
            )
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError:  # its message can quote the file
        raise DescriptorError("the installation file is not valid TOML") from None
    _table(raw, ("installation", "source", *OPTIONAL), "the installation file")
    main = _table(raw.get("installation"), KEYS, "[installation]")

    org = _text(main, "org", "[installation]")
    owner = _text(main, "owner", "[installation]")
    region = _text(main, "region", "[installation]", optional=True)
    if region is not None and not REGION.fullmatch(region):
        raise DescriptorError("[installation] region isn't a region name")
    database = _name(main.get("database", DEFAULT_DATABASE), "[installation] database")
    ops_database = _name(main.get("ops_database", "cdc_ops"), "[installation] ops_database")
    if database == ops_database:
        raise DescriptorError("[installation] database and ops_database must differ")

    listed = main.get("sources")
    if not isinstance(listed, list) or not listed:
        raise DescriptorError("[installation] sources must be a list of at least one source id")
    sources = tuple(_name(value, "[installation] sources") for value in listed)
    if len(set(sources)) != len(sources):
        raise DescriptorError("[installation] sources lists a source twice")

    overrides = {}
    tables = raw.get("source", {})
    if not isinstance(tables, dict):
        raise DescriptorError("[source] must hold one table per source")
    for source, table in tables.items():
        if source not in sources:
            raise DescriptorError("a [source.<id>] table names a source that sources doesn't list")
        where = f"[source.{source}]"
        overrides[source] = _path(_table(table, ("file",), where), "file", where, base)

    return Installation(
        org=org,
        owner=owner,
        region=region,
        database=database,
        ops_database=ops_database,
        sources=sources,
        overrides=overrides,
        **{name: _component(raw, name, base) for name in OPTIONAL},
    )


def _component(raw, name, base):
    if name not in raw:
        return Component()
    where = f"[{name}]"
    table = _table(raw[name], ("mode", *OPTIONAL[name]), where)
    mode = table.get("mode")
    if mode not in MODES:
        raise DescriptorError(f"{where} mode must be one of: {', '.join(MODES)}")
    if mode == ABSENT:
        if len(table) > 1:
            raise DescriptorError(f"{where} with mode absent takes no other key")
        return Component(ABSENT)
    if mode == MANAGED:
        for key in REQUIRED_WHEN_MANAGED[name]:
            if key not in table:
                raise DescriptorError(f"{where} {key} is required when mode is managed")
    values = {}
    for key in OPTIONAL[name]:
        if key not in table:
            continue
        if key == "file":
            values[key] = _path(table, key, where, base)
        elif key == "remove_buttons":
            values[key] = _buttons(table[key], f"{where} {key}")
        else:
            values[key] = _text(table, key, where)
    if values.get("visibility", VISIBILITIES[0]) not in VISIBILITIES:
        raise DescriptorError(f"{where} visibility must be one of: {', '.join(VISIBILITIES)}")
    return Component(mode, **values)


def _buttons(value, where):
    wrong = DescriptorError(
        f'{where} must be a list of "source:action", action one of: {", ".join(ACTIONS)}'
    )
    if not isinstance(value, list):
        raise wrong
    for button in value:
        source, _, action = button.partition(":") if isinstance(button, str) else ("", "", "")
        if action not in ACTIONS:
            raise wrong
        _name(source, where)
    return tuple(value)


def _table(value, allowed, where):
    if not isinstance(value, dict):
        raise DescriptorError(f"{where} must be a table")
    if set(value) - set(allowed):
        raise DescriptorError(f"unknown key in {where}; it takes: {', '.join(allowed)}")
    return value


def _text(table, key, where, optional=False):
    if optional and key not in table:
        return None
    value = table.get(key)
    if not isinstance(value, str) or not value or re.search(r"[\x00-\x1f\x7f]", value):
        raise DescriptorError(f"{where} {key} must be a non-empty string")
    return value


def _name(value, where):
    try:
        return identifier(value)
    except (ValueError, TypeError):
        raise DescriptorError(
            f"{where} takes lowercase letters, digits and underscores (max 63)"
        ) from None


def _path(table, key, where, base):
    value = Path(_text(table, key, where))
    return (Path(base) / value).resolve()
