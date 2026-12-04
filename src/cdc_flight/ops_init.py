"""Alias: `cdc_flight.ops_init` is `cdc_flight.core.ops.ops_init` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.ops import ops_init as _m

sys.modules[__name__] = _m
