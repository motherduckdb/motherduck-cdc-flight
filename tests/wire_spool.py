"""Test support: the core spool fed raw pgoutput wires (R5e of the 0.4.0 refactor).

The core spool (cdc_flight.spool2.Spool) takes decoded messages only (feed_decoded); ingest feeds
the stream's decoded items. Tests that build pgoutput wires feed them through WireSpool, whose
feed is the old Spool.feed body verbatim (pinned in test_spool_decoded). It lives with the tests,
not in src: no src module feeds wires, and a source package may not import the core log.
"""

from cdc_flight.core.log.spool2 import Spool
from cdc_flight.sources.postgres.pgoutput import decode


class WireSpool(Spool):
    def feed(self, wire):
        if len(wire) > self.config.max_event_bytes:
            raise ValueError("pgoutput message exceeds max_event_bytes")
        return self.feed_decoded(decode(wire), wire)
