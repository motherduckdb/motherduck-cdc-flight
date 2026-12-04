"""Alias: `cdc_flight.ops_compact` is `cdc_flight.core.ops.ops_compact` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.ops import ops_compact as _m

sys.modules[__name__] = _m
