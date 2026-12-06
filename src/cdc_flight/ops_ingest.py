"""Alias: `cdc_flight.ops_ingest` is `cdc_flight.core.ops.ops_ingest` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.ops import ops_ingest as _m

sys.modules[__name__] = _m
