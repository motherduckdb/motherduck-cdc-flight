"""Alias: `cdc_flight.append_action` is `cdc_flight.core.actions.append_action` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.actions import append_action as _m

sys.modules[__name__] = _m
