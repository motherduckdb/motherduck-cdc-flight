"""Alias: `cdc_flight.replication` is `cdc_flight.sources.postgres.replication` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.sources.postgres import replication as _m

sys.modules[__name__] = _m
