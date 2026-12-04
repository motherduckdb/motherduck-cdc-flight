"""What apply does with a column dropped at the source (dev-docs/apply.md, dropped
columns): `retire` keeps it in the mirror with its values frozen (the default); `remove`
drops it from the mirror table.

The source's default is an owner setting: the deploy file's `[apply] dropped_columns`,
baked into the apply and table-action stubs (build_flight.py, like pg_ca), never a Flight
config key a runner could override. A table's own setting (apply_state.dropped_columns,
the table-action `set-dropped-columns`) overrides it.
"""

MODES = ("retire", "remove")
DEFAULT = "retire"
# The commands whose stub may bake a default (build_flight.stub, deploy_flights).
COMMANDS = ("apply", "table-action")

_baked = None


class DropModeError(ValueError):
    pass


def check(mode):
    if mode not in MODES:
        raise DropModeError(f"dropped_columns must be one of {', '.join(MODES)}")
    return mode


def bake(mode):
    """Called once by a stub built with a dropped-columns default, before apply runs.
    Repeating the same mode is a no-op; a different one raises."""
    global _baked
    check(mode)
    if _baked is not None and _baked != mode:
        raise DropModeError(f"dropped_columns already baked as {_baked!r}")
    _baked = mode


def source_default():
    """The baked default, else retire."""
    return _baked or DEFAULT


def effective(table_setting, source_setting=""):
    """A table's mode: its own setting, else the source's (a config's, else the baked)."""
    return table_setting or source_setting or source_default()
