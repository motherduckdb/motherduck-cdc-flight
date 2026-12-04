"""Alias: `cdc_flight.type_identity` is `cdc_flight.sources.postgres.type_identity` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.sources.postgres import type_identity as _m

sys.modules[__name__] = _m
