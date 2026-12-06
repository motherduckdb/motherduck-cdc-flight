"""Alias: `cdc_flight.source_label` is `cdc_flight.core.ops.source_label` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.ops import source_label as _m

sys.modules[__name__] = _m
