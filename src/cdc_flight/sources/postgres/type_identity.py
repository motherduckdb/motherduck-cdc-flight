"""Alias: `cdc_flight.sources.postgres.type_identity` is `cdc_flight.core.apply.type_identity` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.apply import type_identity as _m

sys.modules[__name__] = _m
