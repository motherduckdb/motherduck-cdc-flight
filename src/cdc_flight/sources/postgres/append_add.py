"""Append add-table's source checks (adapter.append_add_refusal; D2 step 4e): the source half
of membership's refusal tree, moved verbatim from core/actions/membership.py. Checked in the
order the owner fixes them: a key, a unique index that can be one, the append checks (with the
REPLICA IDENTITY FULL and publication remedies), then the publication. Core keeps the registry
half (registered, another table under the name, the release stamps). `where` is core's
on_primary text: " on the primary" for replica capture, else "".

A module of its own, so only a command that asks this reaches it (catalog.py and capture.py are
read by more commands).
"""

from cdc_flight.core.errors import PreflightError
from cdc_flight.core.runtime.config import table_name
from cdc_flight.sources.postgres import capture, reads
from cdc_flight.sources.postgres import catalog as pg_catalog


def append_add_refusal(pg, publication, table, found, where):
    """The first source check that fails, or None (then core's registry checks run)."""
    schema, name = table_name(table)
    oid = found[0]
    if reads.key(pg, oid):
        return (
            f"{table} has a primary key or replica identity index: add it keyed, not in append mode"
        )
    indexes = pg_catalog.qualifying_unique_indexes(pg, oid)
    if indexes:
        return (
            f"{table} has a unique index that can be its key: capture it keyed instead. Run "
            + " or ".join(pg_catalog.identity_statements(table, indexes))
            + " then add it keyed"
        )
    published = capture.published(pg, publication, oid)
    try:
        pg_catalog.validate_append(pg, table, found)
    except PreflightError as exc:
        if getattr(exc, "reason", None) != "append_identity":
            return str(exc)
        if published:
            # Already published without FULL: its UPDATE and DELETE fail on the source now.
            return f"{exc}. Run {pg_catalog.full_statement(table)}"
        return (
            f"{exc}. Run, in this order: {pg_catalog.full_statement(table)} then "
            + capture.publish_statement(publication, schema, name)
        )
    if not published:
        return f"not in the publication; ask the DBA to run{where}: " + capture.publish_statement(
            publication, schema, name
        )
    return None
