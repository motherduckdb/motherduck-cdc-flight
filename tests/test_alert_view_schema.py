# ruff: noqa: F811 (the imported db fixture is used as a parameter)
"""The alerts view's schema_followed digest rule (docs/alerting.md): one line per schema change a
replica table followed in the last 24 h, from cdc_ops.schema_changes, with the table's History
texts. The texts are in the alert form (no final period)."""

import re

import duckdb
from test_alert_view import _clock, ago, db, deploy, setting  # noqa: F401 (fixtures)

from cdc_flight import alert_rules, alert_view

RETYPED = (
    "type changed from numeric(10,2) to numeric(12,2) in the source table",
    "the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,2) in place; its values "
    "are kept. No resync needed.",
)
RELABELLED = (
    "source table renamed from 'public.old' to 'public.orders'",
    "the replica table was renamed to match. No resync needed.",
)


def change(db, table, code, column, texts, *, hours=1, run="r1", source="s"):
    detail, effect = texts
    db.add("schema_changes", source_id=source, table_name=table, relation_id=7,
           written_at=ago(hours=hours), code=code, column_name=column, detail=detail,
           effect=effect, run_id=run)  # fmt: skip


def followed(db):
    return [a for a in db.alerts() if a["rule"] == "schema_followed"]


def test_a_followed_column_change_is_a_digest_line_with_its_history_texts(db):
    deploy(db)
    change(db, "public.orders", "column_retyped", "amount", RETYPED)
    (a,) = followed(db)
    assert a["severity"] == alert_rules.DIGEST and a["table_name"] == "public.orders"
    assert a["message"] == (
        "Table 'public.orders', column 'amount': type changed from numeric(10,2) to numeric(12,2) "
        "in the source table; the replica table's column changed from DECIMAL(10,2) to "
        "DECIMAL(12,2) in place; its values are kept. No resync needed"
    )
    assert a["action"] == "see the table's History in the operations Dive"
    assert a["run_id"] == "r1" and a["threshold"] is None


def test_a_tables_own_change_names_no_column(db):
    deploy(db)
    change(db, "public.orders", "table_relabelled", None, RELABELLED)
    (a,) = followed(db)
    assert a["message"] == (
        "Table 'public.orders': source table renamed from 'public.old' to 'public.orders'; "
        "the replica table was renamed to match. No resync needed"
    )


def test_each_change_is_its_own_line_and_only_the_last_24_hours(db):
    deploy(db)
    change(db, "public.orders", "column_retyped", "amount", RETYPED, run="r1")
    change(db, "public.orders", "column_retyped", "total", RETYPED, run="r1")  # same run
    change(db, "public.orders", "column_retyped", "amount", RETYPED, run="r2", hours=2)
    change(db, "public.orders", "column_retyped", "old", RETYPED, run="r0", hours=25)  # too old
    assert sorted((a["run_id"], a["message"].split(":")[0]) for a in followed(db)) == [
        ("r1", "Table 'public.orders', column 'amount'"),
        ("r1", "Table 'public.orders', column 'total'"),
        ("r2", "Table 'public.orders', column 'amount'"),
    ]


def test_a_disabled_rule_lists_none(db):
    deploy(db)
    change(db, "public.orders", "column_retyped", "amount", RETYPED)
    setting(db, "s", "schema_followed", enabled=False)
    assert followed(db) == []


def test_an_older_ops_database_without_schema_changes_installs_and_lists_none(tmp_path):
    """A cdc_ops from before cdc_ops.schema_changes: install bootstraps it (the view binds at
    CREATE), and the rule lists nothing."""
    from cdc_flight.ops_schema import TABLES_V2

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    for table, ddl in TABLES_V2.items():
        if table == "schema_changes":
            continue
        body = re.sub(r",PRIMARY KEY\([^)]*\)", "", ddl)
        con.execute(f"CREATE TABLE cdc_ops.main.{table} ({body})")
    con.execute("INSERT INTO cdc_ops.main.ingest_status (source_id) VALUES ('s')")
    assert alert_view.install(con, "cdc_ops") == "created"
    assert con.execute(
        "SELECT count(*) FROM cdc_ops.main.alerts WHERE rule = 'schema_followed'"
    ).fetchone() == (0,)
    assert con.execute("SELECT count(*) FROM cdc_ops.main.schema_changes").fetchone() == (0,)
