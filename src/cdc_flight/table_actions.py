"""Alias: `cdc_flight.table_actions` is `cdc_flight.core.backfill.table_actions` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.backfill import table_actions as _m

sys.modules[__name__] = _m
