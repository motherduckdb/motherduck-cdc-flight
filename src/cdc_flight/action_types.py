"""Alias: `cdc_flight.action_types` is `cdc_flight.core.actions.action_types` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.actions import action_types as _m

sys.modules[__name__] = _m
