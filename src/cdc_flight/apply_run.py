"""Alias: `cdc_flight.apply_run` is `cdc_flight.core.apply.apply_run` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import apply_run as _m

sys.modules[__name__] = _m
