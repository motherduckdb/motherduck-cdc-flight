"""Alias: `cdc_flight.attach` is `cdc_flight.core.apply.attach` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import attach as _m

sys.modules[__name__] = _m
