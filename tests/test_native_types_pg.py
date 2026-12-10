"""Native mirror types through backfill on a real PostgreSQL (dev-docs/apply.md, type mapping
revisions): a generation records its revision at its start, and publication carries it to
apply_state on every path.

- a keyed table's first snapshot under the gate: revision 2 (insert path), physical UUID,
  INTERVAL, VARCHAR[] and BIGINT[] columns, values as the source's;
- its resync with text types (CDC_BACKFILL_TYPES=text): revision 1 (the CAS path);
- an append table's snapshot, then its re-snapshot with text types: the same, on the
  append insert and CAS paths.
"""

import dataclasses

import pytest
from psycopg2 import sql
from test_append_snapshot import _drive
from test_schema_cases import schema_source  # noqa: F401 (fixture)
from test_table_hold import add_to_publication, ingest_once

from cdc_flight.core.actions.membership import add_table
from cdc_flight.core.apply.mirror import NATIVE, NATIVE_TYPES, TEXT_TYPES
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.ops.releases import RELEASE_STAMPED
from cdc_flight.sources.postgres.adapter import PostgresAdapter

PG = pytest.mark.postgres
NATIVE_COLUMNS = {"u": "UUID", "iv": "INTERVAL", "tags": "VARCHAR[]", "ns": "BIGINT[]"}
TEXT_COLUMNS = dict.fromkeys(NATIVE_COLUMNS, "VARCHAR")


def stamp(log, level=NATIVE_TYPES):
    for command in RELEASE_STAMPED:
        log.execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard,not_deployed_by=NULL,not_deployed_at=NULL",
            [command, level],
        )


def setup(schema_source, name, *, keyed):  # noqa: F811
    source, ingest, log, backfill, apply = schema_source
    table = f"{source.schema}.{name}"
    key = "id int PRIMARY KEY, " if keyed else ""
    source.execute(
        sql.SQL("CREATE TABLE {} (" + key + "u uuid, iv interval, tags text[], ns int8[])").format(
            sql.Identifier(name)
        )
    )
    source.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(sql.Identifier(name)))
    source.execute(
        sql.SQL(
            "INSERT INTO {} VALUES ("
            + ("1, " if keyed else "")
            + "'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', interval '-1 year +2 mons -3 days +04:05:06',"
            " ARRAY['a b','NULL',NULL], ARRAY[1,NULL]::int8[])"
        ).format(sql.Identifier(name))
    )
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    stamp(log)
    log.forget()
    mode = {} if keyed else {"mode": "append"}
    added = add_table(
        log, apply, source.con, ingest.publication, table, adapter=PostgresAdapter(), **mode
    )
    assert added.status in ("added", "adopted"), added
    config = dataclasses.replace(backfill.config, publication=ingest.publication)
    snap = Backfill(backfill.con, config, adapter=PostgresAdapter())
    snap.initialize()
    return source, ingest, log, snap, apply, table


def physical(apply, table):
    schema, name = table.split(".")
    rows = apply.con.execute(
        "SELECT column_name,data_type FROM duckdb_columns() WHERE database_name=? "
        "AND schema_name=? AND table_name=?",
        [apply.config.mirror_database, schema, name],
    ).fetchall()
    return {c: t for c, t in rows if c in NATIVE_COLUMNS}


def revisions(snap, relation_id, generation):
    state = snap.execute(
        "SELECT type_mapping FROM {m}apply_state WHERE relation_id=?", [relation_id]
    ).fetchone()[0]
    return state, snap.generation(generation)["type_mapping"]


def values(apply, table):
    schema, name = table.split(".")
    return apply.con.execute(
        f'SELECT u::VARCHAR, iv::VARCHAR, tags::VARCHAR, ns::VARCHAR FROM {apply.mirror}."{schema}"."{name}"'
    ).fetchall()


@PG
@pytest.mark.parametrize("keyed", [True, False], ids=["keyed", "append"])
def test_a_snapshot_records_its_revision_and_a_text_resync_replaces_it(schema_source, keyed):  # noqa: F811
    source, ingest, log, snap, apply, table = setup(
        schema_source, "t_native" if keyed else "t_native_app", keyed=keyed
    )
    relation_id = snap.registered(table, append_ok=True)[0]
    # The first snapshot, every stamped Flight at NATIVE_TYPES: the insert path.
    first = _drive(snap, table, ingest, log)
    assert first.status == "published", first
    assert revisions(snap, relation_id, first.generation) == (NATIVE, NATIVE)
    assert physical(apply, table) == NATIVE_COLUMNS
    assert values(apply, table) == [
        (
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "-10 months -3 days 04:05:06",
            "[a b, 'NULL', NULL]",
            "[1, NULL]",
        )
    ]
    if not keyed:  # an append re-snapshot keeps the old mirror aside: drop it first
        schema, name = table.split(".")
        for (kept,) in apply.con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
            "AND table_name LIKE ?",
            [apply.config.mirror_database, schema, f"{name}__gen_%"],
        ).fetchall():
            apply.con.execute(f'DROP TABLE {apply.mirror}."{schema}"."{kept}"')
    # The owner's resync with text types (the "Resync" action's CDC_TYPES=text): the CAS path.
    snap.requested_types = "text"
    second = _drive(snap, table, ingest, log)
    assert second.status == "published", second
    assert revisions(snap, relation_id, second.generation) == (TEXT_TYPES, TEXT_TYPES)
    assert physical(apply, table) == TEXT_COLUMNS
    assert values(apply, table) == [
        (
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "-10 mons -3 days +04:05:06",
            '{"a b","NULL",NULL}',
            "{1,NULL}",
        )
    ]
