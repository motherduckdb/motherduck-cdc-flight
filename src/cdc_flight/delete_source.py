"""Alias: `cdc_flight.delete_source` is `cdc_flight.core.actions.delete_source` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.actions import delete_source as _m

sys.modules[__name__] = _m
