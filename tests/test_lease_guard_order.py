"""Where writes sit relative to the guard (the lease paragraph of dev-docs/design.md).

A write transaction is fenced only by the guard it runs itself, so:

- every `transaction()` block in the package runs a guard before its first statement, and
- every statement that writes a lease table sits in such a block,

or is listed here with why that's right. Read from the source: a new block or a new write
fails until it is guarded or listed. It can't follow calls, so a helper that writes is
listed with where its callers guard, and a caller added later isn't seen.
"""

import ast
import re
from pathlib import Path

ROOT = Path(__file__).parents[1] / "src" / "cdc_flight"
# cdc_flight/store.py is a store only tests use.
SKIPPED = {"store.py"}
GUARDS = {"guard", "_lease", "take_guard", "guard_generation", "_guard"}
WRITE = re.compile(
    r"(UPDATE|DELETE\s+FROM|INSERT(\s+OR\s+\w+)?\s+INTO)\s+\{[ms]\}"
    r"(apply_state|generations|source|retention|backfill_requests)\b"
)

TAKES = "takes or releases the lease itself"
CREATES = "creates tables or rows that nothing holds yet"
CALLED = "a helper: every caller runs it inside a guarded transaction"
INLINE = "its first statement is the guard's own UPDATE, written out"
RECORD = "an append-only record of a run, not fenced"

UNGUARDED_TRANSACTIONS = {
    # The upgrade journal's claims: its own guard column (tests/test_upgrade_journal.py).
    ("deploy/journal.py", "guarded"): INLINE,
    ("deploy/journal.py", "open"): CREATES,
    ("core/actions/action_base.py", "ensure_previews"): CREATES,
    ("core/actions/action_flight.py", "claim"): "spends a preview; its own compare-and-set",
    ("core/actions/membership.py", "action"): "add-only DDL; the guarded block follows",
    ("core/apply/append_apply.py", "start_append"): "guards when the table already has a row",
    ("core/apply/apply.py", "_start_from_log"): CREATES,
    ("core/apply/apply.py", "step"): CREATES,
    ("core/apply/apply.py", "take_lease"): TAKES,
    ("core/backfill/append_backfill.py", "write"): CREATES,
    ("core/backfill/backfill.py", "_start"): CREATES,
    ("core/backfill/generation_commands.py", "acquire"): TAKES,
    ("core/backfill/queue.py", "step"): CREATES,
    ("core/log/compact.py", "record"): RECORD,
    ("core/log/expiry.py", "record"): RECORD,
    ("core/log/ingest_backend.py", "setup_exclusions"): CREATES,
    ("core/log/ingest_common.py", "register"): CREATES,
    ("core/log/ingest_log2.py", "_add_source_kind"): "an ALTER, then the guard",
    ("core/log/ingest_log2.py", "cut_to_format3"): "an ALTER, a read, then the guard",
    ("core/log/ingest_log2.py", "initialize"): CREATES,
    ("core/log/ingest_log2.py", "protocol_changed"): INLINE,
    ("core/log/retention2.py", "drop_partition"): INLINE,
    ("core/log/retention_common.py", "_release"): "deletes a consumer's own pin",
    ("core/log/retention_common.py", "acquire_compaction"): TAKES,
    ("core/log/retention_common.py", "release_compaction"): TAKES,
    ("core/log/retention_common.py", "step"): CREATES,
}

UNGUARDED_WRITES = {
    ("core/actions/membership.py", "_release_pins"): CALLED,
    ("core/apply/append_apply.py", "start_append"): "guards when the table already has a row",
    ("core/apply/apply.py", "_set_retired"): CALLED,
    ("core/apply/apply.py", "_set_state"): CALLED,
    ("core/apply/apply.py", "_start_from_log"): CREATES,
    ("core/apply/apply.py", "acquire"): TAKES,
    ("core/apply/apply.py", "guard"): "the guard",
    ("core/apply/apply.py", "release"): TAKES,
    ("core/apply/apply.py", "set_state"): CALLED,
    ("core/backfill/append_backfill.py", "write"): CREATES,
    ("core/backfill/backfill.py", "_start"): CREATES,
    ("core/backfill/generation_commands.py", "<module>"): "the guard statement",
    ("core/backfill/generation_commands.py", "_advance"): CALLED,
    ("core/backfill/generation_commands.py", "acquire"): TAKES,
    ("core/backfill/generation_commands.py", "end"): CALLED,
    ("core/backfill/generation_commands.py", "release"): TAKES,
    ("core/backfill/generations.py", "record_failure"): CALLED,
    ("core/backfill/publication_commands.py", "<module>"): CALLED,
    ("core/backfill/publication_commands.py", "retired_delete"): CALLED,
    # The queue's writes are fenced by the queue's guard row (queue._guarded).
    ("core/backfill/queue.py", "_adopt_orphans"): CALLED,
    ("core/backfill/queue.py", "_ask"): CALLED,
    ("core/backfill/queue.py", "_prune"): CALLED,
    ("core/backfill/queue.py", "_record_end_failure"): "passed to _guarded",
    ("core/backfill/queue.py", "_take"): CALLED,
    ("core/backfill/queue.py", "_update"): CALLED,
    ("core/backfill/queue.py", "link"): CALLED,
    ("core/backfill/queue.py", "mark"): CALLED,
    ("core/log/ingest_common.py", "<module>"): "the guard and release statements",
    ("core/log/ingest_common.py", "acquire"): TAKES,
    ("core/log/ingest_common.py", "record_created"): "flags only ever set; no lease needed",
    ("core/log/ingest_common.py", "register"): CREATES,
    ("core/log/ingest_log2.py", "_record_progress"): CALLED,
    ("core/log/ingest_log2.py", "cut_to_format3"): "guards first, past the ALTER and a read",
    ("core/log/ingest_log2.py", "protocol_changed"): INLINE,
    ("core/log/retention2.py", "drop_partition"): INLINE,
    ("core/log/retention_common.py", "<module>"): "statement texts run by guarded callers",
    ("core/log/retention_common.py", "_guard"): "the guard over retention pins",
    ("core/log/retention_common.py", "_lease"): "the guard",
    ("core/log/retention_common.py", "acquire_compaction"): TAKES,
    ("core/log/retention_common.py", "release_compaction"): TAKES,
}


def called(node):
    f = node.func
    return f.attr if isinstance(f, ast.Attribute) else getattr(f, "id", "")


def block_kind(node):
    """ "held" (guards by construction), "transaction", or None."""
    if not isinstance(node, ast.With):
        return None
    names = {called(i.context_expr) for i in node.items if isinstance(i.context_expr, ast.Call)}
    return next((n for n in ("held", "transaction") if n in names), None)


def guards_first(block):
    """A guard call of the block's own (not inside an `if`) before any execute."""
    for statement in block.body:
        value = getattr(statement, "value", None)
        if isinstance(statement, (ast.Expr, ast.Assign)) and isinstance(value, ast.Call):
            if called(value) in GUARDS:
                return True
        if any(isinstance(n, ast.Call) and called(n) == "execute" for n in ast.walk(statement)):
            return False
    return False


def scan(source):
    """(functions with an unguarded transaction, functions writing a lease table outside a
    guarded one)."""
    transactions, writes = set(), set()

    def visit(node, function, guarded):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function, guarded = node.name, False
        if kind := block_kind(node):
            guarded = kind == "held" or guards_first(node)
            if not guarded:
                transactions.add(function)
        if isinstance(node, (ast.Constant, ast.JoinedStr)):
            text = ast.get_source_segment(source, node) or ""
            if not guarded and WRITE.search(text.replace("{{", "{").replace("}}", "}")):
                writes.add(function)
            if isinstance(node, ast.JoinedStr):
                return
        for child in ast.iter_child_nodes(node):
            visit(child, function, guarded)

    visit(ast.parse(source), "<module>", False)
    return transactions, writes


def package():
    transactions, writes = set(), set()
    for path in sorted(ROOT.rglob("*.py")):
        name = path.relative_to(ROOT).as_posix()
        if name in SKIPPED:
            continue
        t, w = scan(path.read_text())
        transactions |= {(name, f) for f in t}
        writes |= {(name, f) for f in w}
    return transactions, writes


def test_every_transaction_guards_first_or_is_listed():
    found, _ = package()
    assert found - set(UNGUARDED_TRANSACTIONS) == set(), "guard it first, or list why not"
    assert set(UNGUARDED_TRANSACTIONS) - found == set(), "stale entries"


def test_every_lease_table_write_is_in_a_guarded_block_or_is_listed():
    _, found = package()
    assert found - set(UNGUARDED_WRITES) == set(), "write it after a guard, or list why not"
    assert set(UNGUARDED_WRITES) - found == set(), "stale entries"


def test_the_scan_sees_what_it_is_for():
    source = """
def fenced(store):
    with store.transaction():
        store.guard()
        store.execute("UPDATE {m}apply_state SET state='live' WHERE token=?")

def predicate_only(store):
    with store.transaction():
        store.execute("UPDATE {m}apply_state SET state='live' WHERE token=?")

def conditional(store, token):
    with store.transaction():
        if token:
            store.guard()
        store.execute("SELECT 1")

def alone(store):
    store.execute(f"DELETE FROM {{s}}source WHERE token={1}")
"""
    assert scan(source) == ({"predicate_only", "conditional"}, {"predicate_only", "alone"})
