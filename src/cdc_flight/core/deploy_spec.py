"""A source kind's deploy spec: what deploy_flights asks of a kind (dev-docs/sources.md; the deploy-by-kind
design). Each kind fills one record in sources/<kind>/deploy_spec.py, and core.kinds.Kind.deploy returns it.

The record is data and pure functions only. core.kinds imports every kind's spec through its factory,
and every command imports core.kinds, so a spec module imports nothing beyond core: no driver, no TLS
module, no tunnel. Which CA a source bakes, and how it's enforced, stays in the kind's TLS module,
which only the deploy tools and the kind's source commands import.
"""

import re
from dataclasses import dataclass
from typing import Callable

# A deploy file's host (a name or an IP literal: never a URL, user@host or :port) and a
# database or user name, for every kind's split form.
HOST = re.compile(
    r"[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?|\[[0-9A-Fa-f:.]{2,45}\]|[0-9A-Fa-f:.]{2,45}"
)  # a name, a bracketed IPv6 literal, or a bare IPv4/IPv6 literal (never an unbalanced bracket)
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$-]{0,62}")


@dataclass(frozen=True)
class DeploySpec:
    # The source database type's name in owner-facing messages ("PostgreSQL", "MySQL").
    label: str
    # The keys the kind's deploy-file section takes ([postgres], [mysql]); any other is refused.
    section_keys: frozenset
    # The kind's extra top-level keys (PostgreSQL: pg_ca, pg_ca_file).
    top_level_keys: frozenset
    # The commands that connect to the source: they get the source secret, its DSN variable, and
    # the kind's TLS and SSH bakes.
    source_commands: tuple
    # The commands `[destructive] enabled = false` opts out of.
    destructive: tuple
    # (section table) -> the kind's Source fields, or ValueError with the message to show.
    validate: Callable
    # (src, command) -> the kind's Flight config values ("" means unset): merged into the
    # command's config template.
    config_values: Callable
    # (src, command) -> the kind's OWNER candidates for an action Flight (filtered to its fields).
    owner_values: Callable
    # (src, command) -> the Flights secret holding the command's source DSN.
    secret_for: Callable
    # (src, command) -> the environment variable that DSN arrives in (<secret>_<key>).
    dsn_env_for: Callable
    # (validated section fields) -> the Flights secret names they name: every other secret in the
    # file (the package token's, the SSH key's) must differ from these.
    secret_names: Callable
    # The package extra a source of this kind installs (MySQL: "mysql"), or None.
    extra: str | None = None
    # Whether stubs bake `SOURCE_KIND = '<kind>'` (core.kinds.bake): False for PostgreSQL, whose
    # stubs never carried one, so none of them change.
    bake_kind: bool = False
    # (src, command) -> (literal lines, bake code): the type's own stub lines, after the SOURCE_KIND
    # bake and before SSH's (MySQL: its server id and CA). None: no lines (PostgreSQL, whose CA and
    # SSH lines are deploy_flights' own).
    bake_lines: Callable | None = None
    # The stub literal holding the type's replica id (MySQL: MYSQL_SERVER_ID), for the plan's
    # clash guard over the deployer's other sources. None: no replica id.
    replica_literal: str | None = None
    # The refusal when another of the deployer's sources bakes the same replica id: a template with
    # {value} and {flight}. Set with replica_literal.
    replica_clash: str | None = None
    # The section key naming a CA file (a path relative to the deploy file), which the deploy tools
    # read and check (core.tls.cas) into the settings' "ca_pem". The spec itself never reads it: a
    # spec imports no TLS module (every command reaches it through core.kinds).
    ca_file_key: str | None = None
    # (src, command) -> the stub's SOURCE_CONNECT settings (core.runtime.source_connect) for a
    # source command in the deploy file's split form, else None. None: the kind has no split form.
    connect_for: Callable | None = None
