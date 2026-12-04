"""Alias: `cdc_flight.append_apply` is `cdc_flight.core.apply.append_apply` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import append_apply as _m

sys.modules[__name__] = _m
