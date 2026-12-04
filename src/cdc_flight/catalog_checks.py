"""Alias: `cdc_flight.catalog_checks` is `cdc_flight.core.apply.catalog_checks` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import catalog_checks as _m

sys.modules[__name__] = _m
