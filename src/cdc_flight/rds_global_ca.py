"""Alias: `cdc_flight.rds_global_ca` is `cdc_flight.core.tls.rds_global_ca` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.tls import rds_global_ca as _m

sys.modules[__name__] = _m
