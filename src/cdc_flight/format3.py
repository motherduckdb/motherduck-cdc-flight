"""Alias: `cdc_flight.format3` is `cdc_flight.core.log.format3` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.log import format3 as _m

sys.modules[__name__] = _m
