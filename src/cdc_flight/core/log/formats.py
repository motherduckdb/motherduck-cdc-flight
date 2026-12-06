"""The change-log formats by source kind (dev-docs/sources.md, "Formats"): the single registry of
which format module reads and writes a store, keyed by (kind, format version). Every format
dispatch in the core resolves through it; core.kinds derives each kind's formats from it.

A store records its kind (protocol_v2.source_kind; NULL is PostgreSQL) and its format_version.
Within a store, chunks, bindings and unit configurations carry a cell mapping revision, which
names a format only together with the store's kind: `by_mapping`.
"""

from cdc_flight.core.errors import SourceMismatch
from cdc_flight.core.log import format2, format3, mysql1

POSTGRES = "postgres"
MYSQL = mysql1.KIND

FORMATS = {
    (POSTGRES, 2): format2,
    (POSTGRES, 3): format3,
    (MYSQL, 1): mysql1,
}
# The item a format's stream yields (dev-docs/sources.md, "The interface"): PostgreSQL's formats
# take the pgoutput-shaped dict with the pgoutput message as its payload, through
# Spool.feed_decoded; mysql 1 takes the neutral message with no payload (the core encodes it).
ITEMS = {
    (POSTGRES, 2): "pgoutput",
    (POSTGRES, 3): "pgoutput",
    (MYSQL, 1): "neutral",
}


def kinds():
    """The source kinds with a format, in registry order."""
    return tuple(dict.fromkeys(kind for kind, _ in FORMATS))


def versions(kind):
    """The format versions a kind's stores can record."""
    return tuple(version for k, version in FORMATS if k == kind)


def module(kind, version):
    """The format module of a store recording (kind, version); an unknown pair is refused with the
    openers' text."""
    found = FORMATS.get((kind, version))
    if found is None:
        raise SourceMismatch("unsupported source protocol")
    return found


def by_mapping(kind, revision):
    """The format module of a cell mapping revision within a kind's line. For PostgreSQL an
    unknown revision resolves to format 2, whose classes refuse it themselves (each site's
    behaviour before the registry); any other kind refuses it here."""
    for (k, _), found in FORMATS.items():
        if k == kind and found.CELL_MAPPING_REVISION == revision:
            return found
    if kind == POSTGRES:
        return format2
    raise ValueError("unsupported cell mapping revision")
