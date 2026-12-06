"""Alias: `cdc_flight.sources.postgres.rds_global_ca` is `cdc_flight.core.tls.rds_global_ca` (shared
by every source kind since 0.5.0). Importing either name gives the same module object."""

import sys

from cdc_flight.core.tls import rds_global_ca as _m

sys.modules[__name__] = _m
