"""Alias: `cdc_flight.source_label` is `cdc_flight.sources.postgres.source_label` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.sources.postgres import source_label as _m

sys.modules[__name__] = _m
