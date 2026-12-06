"""Alias: `cdc_flight.run_logs` is `cdc_flight.core.runtime.run_logs` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.runtime import run_logs as _m

sys.modules[__name__] = _m
