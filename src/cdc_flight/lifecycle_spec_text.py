"""Alias: `cdc_flight.lifecycle_spec_text` is `cdc_flight.core.backfill.lifecycle_spec_text` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.backfill import lifecycle_spec_text as _m

sys.modules[__name__] = _m
