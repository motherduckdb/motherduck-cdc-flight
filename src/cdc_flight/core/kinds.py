"""The store's source kind (R7 of the 0.4.0 refactor; dev-docs/sources.md): protocol_v2.source_kind.

Every opener reads it beside its min_reader gate. NULL is PostgreSQL, and so is a store whose
protocol_v2 doesn't have the column yet (one from before 0.4.0, until its ingest adds it; an apply
or backfill can open it first), and a hand-written 'postgres'. 0.4.0 never writes a kind: a
PostgreSQL store keeps NULL, so no store's bytes change. Any other kind is refused before anything
is written: this build reads PostgreSQL stores only (a MySQL store, from 0.5.0, also raises its
min_reader, which refuses it first).
"""

from cdc_flight.core.errors import SourceMismatch

POSTGRES = "postgres"
# The kind as an opener selects it, never naming the column, which a store from before 0.4.0
# lacks (naming it there is a binder error): NULL when absent or unset.
SQL = "to_json(p)->>'source_kind'"
# Whether the column exists (ingest adds it once, under its lease).
PRESENT_SQL = "list_contains(json_keys(to_json(p)),'source_kind')"


def supported(kind):
    return kind is None or kind == POSTGRES


def credential_parsers():
    """Each supported kind's credential parser, for the run-log redaction (logredact):
    `dsn_parts(value) -> (passwords, hosts, users)`, never raising (the contract is in
    sources/postgres/credentials.py). A static import, so the layout closure sees it."""
    from cdc_flight.sources.postgres import credentials

    return (credentials.dsn_parts,)


def check(kind):
    """The store's kind, refused unless PostgreSQL: SourceMismatch, as the reader gates."""
    if not supported(kind):
        raise SourceMismatch(
            f"unsupported source kind {kind!r}: this build reads PostgreSQL stores only"
        )
    return POSTGRES
