"""Alias: `cdc_flight.quarantine_flight` is `cdc_flight.core.actions.quarantine_flight` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.actions import quarantine_flight as _m

sys.modules[__name__] = _m
