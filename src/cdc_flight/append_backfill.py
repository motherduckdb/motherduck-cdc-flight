"""Alias: `cdc_flight.append_backfill` is `cdc_flight.core.backfill.append_backfill` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.backfill import append_backfill as _m

sys.modules[__name__] = _m
