"""A snapshot reads each column as its type's output text, the text pgoutput sends.

PostgreSQL's cast to text differs from the type's output function for a few types: inet (a host
address gains /32 or /128), boolean (true and false, not t and f), character(n) (the cast drops
its padding) and xml (the cast keeps an XML declaration that the output drops), and domains over
them. A snapshot row and a log row of the same value must hold the same mirror text, or a later
change keyed on that value misses the snapshot's row.
"""

import dataclasses

import pytest
from psycopg2 import sql
from test_append_snapshot import _drive
from test_native_types_pg import stamp
from test_schema_cases import schema_source  # noqa: F401 (fixture)
from test_table_hold import add_to_publication, ingest_once

from cdc_flight.core.actions.membership import add_table
from cdc_flight.core.apply.mirror import NATIVE, TEXT_TYPES
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.sources.postgres.adapter import PostgresAdapter

PG = pytest.mark.postgres
# Every type whose cast to text differs from its output, a domain over one, a composite
# whose fields are all NULL (IS NULL would match it) and a NULL.
TYPES = "ip inet, b boolean, x xml, f out_flag, p out_pair, z text"
VALUES = "'192.168.1.5', true, '<?xml version=\"1.0\"?><a/>', false, ROW(NULL,NULL), NULL"
# The log's text for VALUES.
LOGGED = ("192.168.1.5", "true", "<a/>", "f", "(,)", None)
COLUMNS = ("ip", "b::VARCHAR", "x", "f", "p", "z")


def setup(schema_source, name, columns, rows, mode=None, revision=NATIVE):  # noqa: F811
    source, ingest, log, backfill, apply = schema_source
    source.execute("CREATE DOMAIN out_flag AS boolean")
    source.execute("CREATE TYPE out_pair AS (a int, t text)")
    table = f"{source.schema}.{name}"
    source.execute(sql.SQL("CREATE TABLE {} (" + columns + ")").format(sql.Identifier(name)))
    source.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(sql.Identifier(name)))
    for row in rows:
        source.execute(sql.SQL("INSERT INTO {} VALUES (" + row + ")").format(sql.Identifier(name)))
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    if revision == NATIVE:  # every Flight stamped: a snapshot takes revision 2
        stamp(log)
    log.forget()
    added = add_table(
        log,
        apply,
        source.con,
        ingest.publication,
        table,
        adapter=PostgresAdapter(),
        **({} if mode is None else {"mode": mode}),
    )
    assert added.status in ("added", "adopted"), added
    config = dataclasses.replace(backfill.config, publication=ingest.publication)
    snap = Backfill(backfill.con, config, adapter=PostgresAdapter())
    snap.initialize()
    result = _drive(snap, table, ingest, log)
    assert result.status == "published", result
    assert snap.generation(result.generation)["type_mapping"] == revision
    return source, ingest, log, apply, table


def mirror(apply, table, columns):
    schema, name = table.split(".")
    select = ",".join(columns)
    return apply.con.execute(
        f'SELECT {select} FROM {apply.mirror}."{schema}"."{name}" ORDER BY {select}'
    ).fetchall()


def log_change(source, ingest, log, apply, table, statement):
    name = sql.Identifier(table.split(".")[1])
    source.execute(sql.SQL(statement).format(name))
    ingest_once(ingest, log)
    assert apply.apply_table(table, "log").status == "caught_up"


@PG
@pytest.mark.parametrize("revision", [TEXT_TYPES, NATIVE], ids=["text", "native"])
def test_a_snapshot_row_holds_the_text_the_log_sends_and_its_key_matches(schema_source, revision):  # noqa: F811
    source, ingest, log, apply, table = setup(
        schema_source,
        "t_out",
        f"k char(4) PRIMARY KEY, {TYPES}, n int",
        [f"'ab', {VALUES}, 1", f"'cd', {VALUES}, 1"],
        revision=revision,
    )
    assert mirror(apply, table, ("k", *COLUMNS)) == [("ab  ", *LOGGED), ("cd  ", *LOGGED)]
    log_change(source, ingest, log, apply, table, f"INSERT INTO {{}} VALUES ('ef', {VALUES}, 1)")
    assert mirror(apply, table, ("k", *COLUMNS))[-1] == ("ef  ", *LOGGED)
    # A change keyed on a snapshot row finds it: no second row, no row left behind.
    log_change(source, ingest, log, apply, table, "UPDATE {} SET n=2 WHERE k='ab'")
    log_change(source, ingest, log, apply, table, "DELETE FROM {} WHERE k='cd'")
    assert mirror(apply, table, ("k", "n")) == [("ab  ", 2), ("ef  ", 1)]


@PG
def test_a_change_keyed_on_a_snapshot_inet_row_finds_it(schema_source):  # noqa: F811
    source, ingest, log, apply, table = setup(
        schema_source,
        "t_out_ip",
        "ip inet PRIMARY KEY, n int",
        ["'192.168.1.5', 1", "'::1', 1", "'10.0.0.0/8', 1"],
    )
    assert mirror(apply, table, ("ip", "n")) == [
        ("10.0.0.0/8", 1),
        ("192.168.1.5", 1),
        ("::1", 1),
    ]
    log_change(source, ingest, log, apply, table, "UPDATE {} SET n=2 WHERE ip='192.168.1.5'")
    log_change(source, ingest, log, apply, table, "DELETE FROM {} WHERE ip='::1'")
    assert mirror(apply, table, ("ip", "n")) == [("10.0.0.0/8", 1), ("192.168.1.5", 2)]


@PG
def test_an_append_snapshot_row_holds_the_text_the_log_sends(schema_source):  # noqa: F811
    source, ingest, log, apply, table = setup(
        schema_source, "t_out_app", f"k char(4), {TYPES}", [f"'ab', {VALUES}"], mode="append"
    )
    assert mirror(apply, table, ("k", *COLUMNS)) == [("ab  ", *LOGGED)]
    log_change(source, ingest, log, apply, table, f"INSERT INTO {{}} VALUES ('ab', {VALUES})")
    assert mirror(apply, table, ("k", *COLUMNS)) == [("ab  ", *LOGGED)] * 2
