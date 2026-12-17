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


def text(node):
    """A string expression's text, with "{}" for anything computed: a constant, an f-string, or
    a `+` chain of them (SQL is often built as "…" + ",".join(…) + "…")."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else "{}"
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "{}" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return text(node.left) + text(node.right)
    return "{}"


def consumed(node):
    """The nodes text() joins into a `+` chain's text: the chain's additions and their direct
    string operands. A call or generator in the chain is "{}" there, so its own strings aren't
    consumed: they're scanned on their own."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return {id(node)} | consumed(node.left) | consumed(node.right)
    if isinstance(node, (ast.Constant, ast.JoinedStr)):
        return {id(node)}
    return set()


def strings(tree):
    """Each string expression's text: whole `+` chains (outermost only), and every string the
    chains don't consume (f-strings, constants, including those inside a chain's calls)."""
    inner = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            inner |= consumed(node) - {id(node)}
    for node in ast.walk(tree):
        if id(node) in inner:
            continue
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            yield node.lineno, text(node)
        elif isinstance(node, ast.JoinedStr) or (
            isinstance(node, ast.Constant) and isinstance(node.value, str)
        ):
            yield node.lineno, text(node)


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


def test_the_backstop_joins_sql_built_with_plus():
    """sql_fold builds SQL as "…" + ",".join(known) + "…": the arrow is in a later piece."""
    source = (
        'sql = "list_filter([" + ",".join(known) + "]::INTEGER[],x->x IS NOT NULL) AS k,"\n'
        'ok = "list_filter([" + ",".join(known) + "]::INTEGER[],lambda x: x IS NOT NULL)"\n'
    )
    found = [line for line, text in strings(ast.parse(source)) if LAMBDA.search(text)]
    assert found == [1]


@pytest.mark.parametrize(
    "source",
    [
        'sql = "SELECT " + ",".join(f"list_transform({c}, x->x+1)" for c in cols)',
        'sql = "SELECT " + wrap("list_filter(k, x->x IS NULL)")',
        'sql = wrap("SELECT " + "list_filter(k, x->x IS NULL)")',
    ],
)
def test_the_backstop_sees_strings_nested_in_a_plus_chain(source):
    """A string inside a chain's call or generator is scanned on its own."""
    assert any(LAMBDA.search(text) for _, text in strings(ast.parse(source)))
