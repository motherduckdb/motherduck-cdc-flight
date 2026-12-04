"""Alias: `cdc_flight.flight_schedules` is `cdc_flight.core.runtime.flight_schedules` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.runtime import flight_schedules as _m

sys.modules[__name__] = _m
