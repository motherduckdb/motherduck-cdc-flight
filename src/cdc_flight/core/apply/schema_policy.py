"""What apply does with two kinds of source schema change it can follow without a resync
(dev-docs/apply.md, schema changes):

- `type_widening`: a column's type widened at the source to one the mirror column can
  take in place, values kept. `in_place` (the default) changes the mirror column's type;
  `hold` holds the table, as before.
- `table_renames`: a table renamed at the source within its schema, onto a free name.
  `follow` (the default) renames the mirror table to match; `hold` holds the table
  (`renamed`), as before.

Each source default is an owner setting: the deploy file's `[apply] type_widening` and
`[apply] table_renames`, baked into the apply and table-action stubs (build_flight.py, as
drop_mode's), never a Flight config key a runner could override. A table's own setting
(apply_state.type_widening and table_renames, the table-action `set-schema-policy`)
overrides it. Either takes effect only at SCHEMA_FOLLOW: below it every widening and
rename holds exactly as before.
"""

TYPE_WIDENING = "type_widening"
TABLE_RENAMES = "table_renames"
MODES = {TYPE_WIDENING: ("in_place", "hold"), TABLE_RENAMES: ("follow", "hold")}
DEFAULTS = {TYPE_WIDENING: "in_place", TABLE_RENAMES: "follow"}
# The commands whose stub may bake a default (build_flight.stub, deploy_flights).
# table-membership: follow-rename resolves the table's table_renames itself.
COMMANDS = ("apply", "table-action", "table-membership")
# The release level from which every command that opens the change log follows a widening
# or a rename (releases.LOG_READERS; releases.schema_follow_ready).
SCHEMA_FOLLOW = 9
# Said wherever a setting waits for that level (the plan lines and the action's result).
GATE_CLAUSE = "; takes effect once every Flight runs a release that follows schema changes"

_baked = {}


class SchemaPolicyError(ValueError):
    pass


def check(setting, mode):
    if setting not in MODES:
        raise SchemaPolicyError(f"unknown schema policy {setting!r}")
    if mode not in MODES[setting]:
        raise SchemaPolicyError(f"{setting} must be one of {', '.join(MODES[setting])}")
    return mode


def bake(setting, mode):
    """Called once per setting by a stub built with a non-default, before apply runs.
    Repeating the same mode is a no-op; a different one raises."""
    check(setting, mode)
    if _baked.get(setting, mode) != mode:
        raise SchemaPolicyError(f"{setting} already baked as {_baked[setting]!r}")
    _baked[setting] = mode


def source_default(setting):
    """The baked default, else the setting's default."""
    check(setting, DEFAULTS.get(setting, ""))
    return _baked.get(setting) or DEFAULTS[setting]


def effective(setting, table_setting, source_setting=""):
    """A table's mode: its own setting, else the source's (a config's, else the baked)."""
    return table_setting or source_setting or source_default(setting)
