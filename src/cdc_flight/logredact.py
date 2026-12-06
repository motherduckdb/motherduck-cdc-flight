"""Alias: `cdc_flight.logredact` is `cdc_flight.core.runtime.logredact` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.runtime import logredact as _m

sys.modules[__name__] = _m
