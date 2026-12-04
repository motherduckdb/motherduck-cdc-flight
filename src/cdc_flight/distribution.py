"""Alias: `cdc_flight.distribution` is `cdc_flight.core.runtime.distribution` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.runtime import distribution as _m

sys.modules[__name__] = _m
