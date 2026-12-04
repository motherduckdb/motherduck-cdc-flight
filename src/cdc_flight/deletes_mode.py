"""Alias: `cdc_flight.deletes_mode` is `cdc_flight.core.apply.deletes_mode` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import deletes_mode as _m

sys.modules[__name__] = _m
