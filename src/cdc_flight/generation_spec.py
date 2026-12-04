"""Alias: `cdc_flight.generation_spec` is `cdc_flight.core.backfill.generation_spec` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.backfill import generation_spec as _m

sys.modules[__name__] = _m
