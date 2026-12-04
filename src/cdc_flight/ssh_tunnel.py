"""Alias: `cdc_flight.ssh_tunnel` is `cdc_flight.sources.postgres.ssh_tunnel` (moved in R6 of the 0.4.0 refactor).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.sources.postgres import ssh_tunnel as _m

sys.modules[__name__] = _m
