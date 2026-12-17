"""Arrow lambdas (`x -> e`) are refused in the tests on every duckdb, as duckdb 2.0 refuses them.

conftest sets lambda_syntax='DISABLE_SINGLE_ARROW' on every connection and cursor, so a SQL string
that still uses one fails the suite on 1.5 too. A source scan of SQL-looking strings is the backstop.
"""

import ast
import re
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
ARROW = "SELECT list_transform([1, 2], x -> x + 1)"


@pytest.mark.parametrize("opener", ["connect", "cursor"])
def test_an_arrow_lambda_is_refused(opener):
    con = duckdb.connect()
    if opener == "cursor":
        con = con.cursor()
    with pytest.raises(duckdb.BinderException, match="lambda"):
        con.execute(ARROW)
    with pytest.raises(duckdb.BinderException, match="lambda"):
        con.execute("SELECT COLUMNS(c -> c = 'i') FROM (SELECT 1 AS i)")


def test_the_lambda_keyword_and_json_arrows_still_work():
    con = duckdb.connect()
    assert con.execute("SELECT list_transform([1, 2], lambda x: x + 1)").fetchall() == [([2, 3],)]
    assert (
        con.execute("""SELECT '{"a": 1}'::JSON ->> 'a', '{"a": 1}'::JSON -> 'a'""").fetchone()[0]
        == "1"
    )


# The backstop: SQL-looking string constants under src/ with an arrow lambda. Prose ("a -> b") and
# JSON (`->>`, `-> 'key'`) aren't matched: only arrows inside a SQL function call's parentheses.
LAMBDA = re.compile(
    r"\b(?:list_\w+|array_\w+|COLUMNS|apply|map_\w+)\s*\((?:[^()]|\([^()]*\))*?"
    r"(?:\b[a-z_]\w*|\(\s*[a-z_]\w*(?:\s*,\s*[a-z_]\w*)*\s*\))\s*->(?!>)\s*(?!')"
)


def strings(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.lineno, node.value
        elif isinstance(node, ast.JoinedStr):
            yield (
                node.lineno,
                "".join(v.value if isinstance(v, ast.Constant) else "{}" for v in node.values),
            )


def test_no_arrow_lambda_in_sql_under_src():
    found = [
        f"{path.relative_to(ROOT)}:{line}"
        for path in sorted((ROOT / "src").rglob("*.py"))
        for line, text in strings(ast.parse(path.read_text()))
        if LAMBDA.search(text)
    ]
    assert found == []


@pytest.mark.parametrize(
    "text,hit",
    [
        ("list_filter(k,x->x IS NULL)", True),
        ("list_transform(d.kp,p->{})", True),
        ("COLUMNS(c -> NOT starts_with(c, '_cdc_'))", True),
        ("list_reduce(l, (a, b) -> a + b)", True),
        ("list_filter(k, lambda x: x IS NULL)", False),
        ("to_jsonb(s)->>'conflicting'", False),
        ("PostgreSQL connection: whole-DSN secret -> password-only secret", False),
    ],
)
def test_the_backstop_sees_arrows_in_sql_only(text, hit):
    assert bool(LAMBDA.search(text)) is hit
