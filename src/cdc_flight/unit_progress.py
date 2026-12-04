"""Alias: `cdc_flight.unit_progress` is `cdc_flight.core.log.unit_progress` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.log import unit_progress as _m

sys.modules[__name__] = _m
