"""Alias: `cdc_flight.explain` is `cdc_flight.core.runtime.explain` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.runtime import explain as _m

sys.modules[__name__] = _m
