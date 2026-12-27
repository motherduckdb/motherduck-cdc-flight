"""How many backfills the queue runs at once: the deploy file's `[backfill] concurrency`,
baked into the backfill stub only (build_flight.py), never a Flight config key a runner could
override."""

MINIMUM, MAXIMUM, DEFAULT = 1, 4, 2
# The commands whose stub may bake it.
COMMANDS = ("backfill",)

_baked = None


def check(value):
    if type(value) is not int or not MINIMUM <= value <= MAXIMUM:
        raise ValueError(f"concurrency must be a whole number from {MINIMUM} to {MAXIMUM}")
    return value


def bake(value):
    """Called once by a stub built with a setting, before backfill runs. Repeating the same
    value is a no-op; a different one raises."""
    global _baked
    check(value)
    if _baked is not None and _baked != value:
        raise ValueError(f"concurrency already baked as {_baked}")
    _baked = value


def limit():
    return _baked or DEFAULT
