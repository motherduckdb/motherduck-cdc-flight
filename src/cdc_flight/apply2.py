"""Alias: `cdc_flight.apply2` is `cdc_flight.core.apply.apply2` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import apply2 as _m

sys.modules[__name__] = _m
