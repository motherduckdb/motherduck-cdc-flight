"""Alias: `cdc_flight.ingest_log` is `cdc_flight.core.log.ingest_log` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.log import ingest_log as _m

sys.modules[__name__] = _m
