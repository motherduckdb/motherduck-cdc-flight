"""Alias: `cdc_flight.tables_cli` is `cdc_flight.core.ops.tables_cli` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.ops import tables_cli as _m

sys.modules[__name__] = _m
