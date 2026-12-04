"""Alias: `cdc_flight.hold_codes` is `cdc_flight.core.ops.hold_codes` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.ops import hold_codes as _m

sys.modules[__name__] = _m
