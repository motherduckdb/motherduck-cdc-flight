"""Alias: `cdc_flight.ingest_backend` is `cdc_flight.core.log.ingest_backend` (moved in the 0.5.0 module cleanup).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.core.log import ingest_backend as _m

sys.modules[__name__] = _m
