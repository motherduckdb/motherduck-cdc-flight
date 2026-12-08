"""The SourceAdapter conformance suite (R8; dev-docs/sources.md, "Contracts (each one a
conformance test)" and "Conventions every adapter maps into").

Every test runs against each kind's harness: PostgreSQL (conformance_pg.py, on CDC_TEST_PG_DSN)
and the in-memory reference adapter (conformance_memory.py, a test double). A harness drives its
source and nothing else; the assertions are here. A test a harness can't drive is skipped by the
harness's capability flags, never by kind.

The stream properties read messages through a small interpreter over the format-2/3 message
shape, by the names spool2 declares (DECODED_KEYS, DECODED_KINDS) and feed_decoded reads. A
source with another format line brings that format's acceptance test (as
test_postgres_items_build_units_in_the_spool does for formats 2 and 3).

Nothing here depends on timing: interleavings are driven from the test thread, reads are bounded
by a message count, and acknowledgement is checked by a bounded poll.
"""

import ast
import inspect
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from conformance_memory import MemoryHarness

from cdc_flight.core import adapter as core
from cdc_flight.core.errors import HistoryDropped, SourceMismatch
from cdc_flight.core.log import spool2

ROOT = Path(__file__).resolve().parents[1]
KEY = dict(zip(spool2.DECODED_KEYS, spool2.DECODED_KEYS))  # a missing name is a KeyError
KIND = dict(zip(spool2.DECODED_KINDS, spool2.DECODED_KINDS))
CHANGES = (KIND["insert"], KIND["update"], KIND["delete"])


def pg_harness():
    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    from conformance_pg import PostgresHarness

    return PostgresHarness(dsn)


@pytest.fixture(params=["memory", "memory_refuses_at_start", "postgres"])
def harness(request):
    """Each kind's harness. The memory source runs twice: refusing a lost history in
    retention, as PostgreSQL does, and at start, as a source whose stream knows it (MySQL's
    purged binlog) does; the contract accepts either."""
    if request.param == "postgres":
        made = pg_harness()
    else:
        made = MemoryHarness(refuses_at_start=request.param.endswith("at_start"))
    try:
        yield made
    finally:
        made.close()


@pytest.fixture(params=["memory", "memory_refuses_at_start", "postgres"])
def private_harness(request):
    """`harness`, with PostgreSQL's in a database of its own (private_pg_database): a test that
    opens two streams from one position must not see another session's catalog activity.
    Concurrent DDL in a shared database invalidates pgoutput's per-session relation cache,
    which then sends a Relation again mid-stream."""
    if request.param == "postgres":
        request.getfixturevalue("private_pg_database")
        made = pg_harness()
    else:
        made = MemoryHarness(refuses_at_start=request.param.endswith("at_start"))
    try:
        yield made
    finally:
        made.close()


def needs(harness, capability):
    if capability not in harness.capabilities:
        pytest.skip(f"the {harness.kind} harness can't drive {capability}")


# The interpreter ---------------------------------------------------------------------------------


def read(stream, commits, limit=500):
    """Items until `commits` transactions with at least one change arrived (bounded by `limit`
    reads). An empty transaction (a DDL statement's, which PostgreSQL before 15 sends and 15+
    skips) may or may not be delivered, so it never counts."""
    items, seen, changed = [], 0, False
    for _ in range(limit):
        item = stream.read(1.0)
        if item is None:
            continue
        items.append(item)
        kind = item.message[KEY["kind"]]
        if kind == KIND["begin"]:
            changed = False
        elif kind in CHANGES:
            changed = True
        elif kind == KIND["commit"] and changed:
            seen += 1
            if seen == commits:
                return items
    raise AssertionError(f"{seen} of {commits} commits arrived in {limit} reads")


def transactions(items):
    """[{xid, commit, end, time, changes: [(op, oid, old, new)], index}] in stream order (the
    transactions with changes), and every relation message with its position in the stream."""
    txns, relations, current = [], [], None
    for index, item in enumerate(items):
        message, kind = item.message, item.message[KEY["kind"]]
        if kind == KIND["begin"]:
            assert current is None, "a Begin inside a transaction"
            current = dict(xid=message[KEY["xid"]], final=message[KEY["final_lsn"]],
                           time=message[KEY["time"]], changes=[], index=index)  # fmt: skip
        elif kind == KIND["relation"]:
            relations.append((index, message[KEY["relation"]]))
        elif kind in CHANGES:
            assert current is not None, "a change outside a transaction"
            current["changes"].append(
                (kind, message[KEY["oid"]], message[KEY["old"]], message[KEY["new"]], index)
            )
        elif kind == KIND["commit"]:
            assert current is not None, "a Commit outside a transaction"
            current.update(commit=message[KEY["lsn"]], end=message[KEY["end"]])
            if current["changes"]:  # an empty transaction is the source's to send or skip
                txns.append(current)
            current = None
    return txns, relations


# The items that make frames: a transaction's boundaries and its changes. A Relation is session
# state (the source may send one again at any point, as pgoutput does after a relation cache
# invalidation), so a re-read compares each relation's latest descriptor, not where it was sent.
FRAME_KINDS = (KIND["begin"], *CHANGES, KIND["truncate"], KIND["commit"])


def frame_payloads(items):
    return [item.payload for item in items if item.message[KEY["kind"]] in FRAME_KINDS]


def latest_descriptors(items):
    """{relation id: its last descriptor} over the items: what the core keeps per relation."""
    found = {}
    for item in items:
        if item.message[KEY["kind"]] == KIND["relation"]:
            relation = item.message[KEY["relation"]]
            found[relation_oid(relation)] = repr(relation)
    return found


def relation_oid(relation):
    return relation["oid"] if isinstance(relation, dict) else relation.oid


def cell_kinds(cells):
    return [c.kind for c in cells]


def started(harness):
    """The harness's capture, and its stream's start: the capture's confirmed point at its
    creation, the first position it has history from (a source may refuse any earlier one)."""
    assert harness.capture() == "created"
    return harness.confirmed()


def config_with(harness, **changes):
    return harness.config(**changes)


# C1: order --------------------------------------------------------------------------------------


def test_c1_changes_come_between_begin_and_commit_in_commit_order(harness):
    a = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    b = harness.create_table("b", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "a1"}))
    harness.commit(("insert", "b", {"id": 1, "v": "b1"}), ("update", "a", {"id": 1}, {"v": "a2"}))
    harness.commit(("delete", "b", {"id": 1}))
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 3))
    finally:
        stream.close()
    assert [[(op, oid) for op, oid, *_ in t["changes"]] for t in txns] == [
        [("insert", a)],
        [("insert", b), ("update", a)],
        [("delete", b)],
    ]
    commits = [t["commit"] for t in txns]
    assert commits == sorted(commits) and len(set(commits)) == 3  # never backwards
    assert all(t["final"] == t["commit"] and t["end"] > t["commit"] for t in txns)


# C2: relations ----------------------------------------------------------------------------------


def test_c2_a_relation_precedes_a_tables_first_change_and_each_schema_change(harness):
    a = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    harness.add_column("a", "w", "text")
    harness.commit(("insert", "a", {"id": 2, "v": "y", "w": "z"}))
    stream = harness.open(start)
    try:
        txns, relations = transactions(read(stream, 2))
    finally:
        stream.close()
    for txn in txns:
        (_, oid, *_, index) = txn["changes"][0]
        before = [r for i, r in relations if i < index and relation_oid(r) == a]
        assert before, "a change before its table's relation"
    first, second = (t["changes"][0][-1] for t in txns)
    between = [r for i, r in relations if first < i < second and relation_oid(r) == a]
    assert between, "no relation after the schema change"


def test_c2_the_same_table_gives_the_same_descriptor(private_harness):
    harness = private_harness
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    descriptors = []
    for _ in range(2):
        stream = harness.open(start)
        try:
            descriptors.append(latest_descriptors(read(stream, 1)))
        finally:
            stream.close()
    assert descriptors[0] == descriptors[1] and descriptors[0]


# C3: acknowledge --------------------------------------------------------------------------------


def test_c3_acknowledge_never_confirms_past_the_cores_checkpoint(harness):
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    for i in range(3):
        harness.commit(("insert", "a", {"id": i, "v": "x"}))
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 3))
        checkpoint = core.Position(txns[0]["end"])
        stream.acknowledge(checkpoint)
        for _ in range(10):  # bounded: reads pump the source's status exchanges
            stream.read(0.2)
            assert harness.confirmed().lsn <= checkpoint.lsn
    finally:
        stream.close()
    assert harness.confirmed().lsn <= checkpoint.lsn


# C4: payload ------------------------------------------------------------------------------------


def test_c4_rereading_a_position_yields_the_same_bytes(private_harness):
    """The frames a re-read produces are byte-identical, and each relation's latest descriptor
    is the same; where a source sends a Relation is session state, not part of the contract."""
    harness = private_harness
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}), ("insert", "a", {"id": 2, "v": "y"}))
    harness.commit(("update", "a", {"id": 1}, {"v": "z"}))
    reads = []
    for _ in range(2):  # no acknowledgement between the two reads
        stream = harness.open(start)
        try:
            reads.append(read(stream, 2))
        finally:
            stream.close()
    assert frame_payloads(reads[0]) == frame_payloads(reads[1])
    assert frame_payloads(reads[0])
    assert latest_descriptors(reads[0]) == latest_descriptors(reads[1])
    assert latest_descriptors(reads[0])


def test_the_reread_comparison_ignores_a_resent_relation_but_not_a_changed_frame():
    def item(kind, payload, **fields):
        message = {KEY["kind"]: kind, **{KEY[k]: v for k, v in fields.items()}}
        return SimpleNamespace(message=message, payload=payload)

    rel = SimpleNamespace(oid=7, descriptor="d")
    first = [item("begin", b"B"), item("relation", b"R", relation=rel), item("insert", b"I1"),
             item("commit", b"C")]  # fmt: skip
    resent = first[:3] + [item("relation", b"R", relation=rel)] + first[3:]
    assert frame_payloads(first) == frame_payloads(resent)
    assert latest_descriptors(first) == latest_descriptors(resent)
    changed = first[:2] + [item("insert", b"I2")] + first[3:]
    assert frame_payloads(first) != frame_payloads(changed)
    other = first[:1] + [item("relation", b"R", relation=SimpleNamespace(oid=7, descriptor="e"))]
    assert latest_descriptors(first) != latest_descriptors(other + first[2:])


# C5: chunks -------------------------------------------------------------------------------------


def test_c5_a_chunk_reads_the_committed_rows_and_the_position_before_it_bounds_them(harness):
    oid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(*[("insert", "a", {"id": i, "v": f"v{i}"}) for i in range(1, 6)])
    config = harness.config()
    position = harness.adapter.current_position(harness.session, config)
    harness.commit(("insert", "a", {"id": 6, "v": "v6"}))  # after the position, before the chunk
    reader = harness.adapter.chunk_reader(
        harness.chunk_session(),
        (oid, harness.tag if harness.kind == "postgres" else "memory", "a"),
        [SimpleNamespace(name="id"), SimpleNamespace(name="v")],
        ["id"],
        {"id": "integer"},
        timeout_seconds=30,
        max_bytes=1 << 20,
    )
    first = reader.read(None, 4)
    rest = reader.read(first.rows[-1][:1], 100)
    assert [r[0] for r in first.rows + rest.rows] == [str(i) for i in range(1, 7)]
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 2))
    finally:
        stream.close()
    assert txns[1]["commit"] >= position.lsn  # the row the chunk saw commits at or after it


# C6: the marker ---------------------------------------------------------------------------------


def test_c6_the_marker_is_delivered_after_every_earlier_commit(harness):
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    harness.commit(("insert", "a", {"id": 2, "v": "y"}))
    harness.adapter.write_marker(harness.session, harness.config(), "conf:1", "token-1")
    pulse = harness.relation_id("pulse")
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 3))
    finally:
        stream.close()
    marked = [i for i, t in enumerate(txns) if any(oid == pulse for _, oid, *_ in t["changes"])]
    assert marked == [2]


# C7: resuming -----------------------------------------------------------------------------------


REFUSALS = (HistoryDropped, SourceMismatch)


def resume(harness, checkpoint):
    """The core's order: retention at the durable checkpoint, then open and start the stream
    there, then read. Returns the first transaction with changes delivered after the
    checkpoint, or the refusal, by whichever of retention, start or a read refused, as long
    as no change was yielded before it (a refusal after a change fails)."""
    try:
        harness.adapter.retention(harness.session, harness.config(), harness.tag, checkpoint)
        stream = harness.open(checkpoint)
    except REFUSALS as exc:
        return exc
    items = []
    try:
        for _ in range(500):
            try:
                item = stream.read(1.0)
            except REFUSALS as exc:
                changed = [i for i in items if i.message[KEY["kind"]] in CHANGES]
                assert not changed, f"refused after {len(changed)} changes were yielded"
                return exc
            if item is None:
                continue
            items.append(item)
            txns, _ = transactions(items)
            if txns:
                return txns[0]
        raise AssertionError("no transaction arrived after the checkpoint")
    finally:
        stream.close()


def test_c7_resuming_delivers_every_commit_after_the_checkpoint(harness):
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    harness.commit(("insert", "a", {"id": 2, "v": "y"}))
    stream = harness.open(start)
    try:
        first, second = transactions(read(stream, 2))[0]
    finally:
        stream.close()
    txn = resume(harness, core.Position(first["end"]))
    assert not isinstance(txn, Exception), txn
    assert txn["commit"] == second["commit"]  # the first commit after the checkpoint


def test_c7_a_lost_history_refuses_before_any_change_never_skips(harness):
    needs(harness, "lose_history")
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    for i in range(3):
        harness.commit(("insert", "a", {"id": i, "v": "x"}))
    stream = harness.open(start)
    try:
        first, second, third = transactions(read(stream, 3))[0]
    finally:
        stream.close()
    harness.lose_history(core.Position(second["end"]))  # the source no longer has `second`
    txn = resume(harness, core.Position(first["end"]))
    if isinstance(txn, Exception):
        return  # refused (by retention, start or a read) before any change: the contract
    assert txn["commit"] == second["commit"], "resumed past the checkpoint silently"


def test_c7_another_server_has_another_identity(harness):
    needs(harness, "other_server")
    config = harness.config()
    mine = harness.adapter.identity(config)
    assert harness.adapter.identity(config) == mine  # stable
    assert harness.other_server().identity(config) != mine


# Conventions ------------------------------------------------------------------------------------


def test_position_text_is_the_cores_x_y():
    assert core.Position((0x1A << 32) | 0x2B).text() == "1A/2B"
    assert core.Position(0).text() == "0/0"


def test_commit_time_is_microseconds_since_2000(harness):
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    at = harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    stream = harness.open(start)
    try:
        (txn,) = transactions(read(stream, 1))[0]
    finally:
        stream.close()
    assert abs(txn["time"] - at) < 60_000_000  # within a minute of the source's own clock


def test_relation_ids_survive_a_rename_and_a_reconnect(harness):
    needs(harness, "rename")
    oid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    harness.rename("a", "renamed")
    harness.commit(("insert", "renamed", {"id": 2, "v": "y"}))
    for _ in range(2):  # a reconnect: a new stream from the same start
        stream = harness.open(start)
        try:
            txns, _ = transactions(read(stream, 2))
        finally:
            stream.close()
        assert [t["changes"][0][1] for t in txns] == [oid, oid]
    facts = harness.adapter.describe(harness.session, [harness.qualified("renamed")])
    assert facts[harness.qualified("renamed")]["relation_id"] == oid


@pytest.mark.parametrize("identity", ["default", "full"])
def test_a_deletes_old_image_is_the_key_or_every_column(harness, identity):
    if identity == "full":
        needs(harness, "identity_full")
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"], identity=identity)
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    harness.commit(("delete", "a", {"id": 1}))
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 2))
    finally:
        stream.close()
    (op, _, old, new, _) = txns[1]["changes"][0]
    assert (op, new) == ("delete", None)
    values = [c.value for c in old]
    assert values == (["1", None] if identity == "default" else ["1", "x"])


def test_an_unsent_value_is_unchanged_never_a_guess(harness):
    needs(harness, "toast")
    harness.create_table("a", [("id", "int"), ("big", "text"), ("v", "text")], ["id"])
    start = started(harness)
    # Large and incompressible: stored out of line, so an update that leaves it doesn't send it.
    big = "".join(f"{i:08x}" for i in range(20_000))
    harness.commit(("insert", "a", {"id": 1, "big": big, "v": "x"}))
    harness.commit(("update", "a", {"id": 1}, {"v": "y"}))
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 2))
    finally:
        stream.close()
    (_, _, _, new, _) = txns[1]["changes"][0]
    assert cell_kinds(new) == ["value", "unchanged", "value"]


def test_a_format_2_3_source_never_yields_an_invalid_cell(harness):
    """The `invalid` cell kind (core.adapter INVALID_CODES) is a neutral-message source's
    (MySQL's): a format-2/3 stream's cells are values, nulls or unchanged, whatever the value,
    so its spool never omits a change for one."""
    harness.create_table("a", [("id", "int"), ("d", "date"), ("v", "text")], ["id"])
    start = started(harness)
    harness.commit(("insert", "a", {"id": 1, "d": "infinity", "v": None}))
    harness.commit(("update", "a", {"id": 1}, {"d": "0001-01-01", "v": "é"}))
    harness.commit(("delete", "a", {"id": 1}))
    stream = harness.open(start)
    try:
        txns, _ = transactions(read(stream, 3))
    finally:
        stream.close()
    kinds = {
        c.kind
        for t in txns
        for (_, _, old, new, _) in t["changes"]
        for cells in (old, new)
        if cells is not None
        for c in cells
    }
    assert kinds <= {"value", "null", "unchanged"} and "value" in kinds


# The capture ------------------------------------------------------------------------------------


def test_ensure_capture_without_create_only_reads(harness):
    config = harness.config()
    assert harness.adapter.ensure_capture(harness.session, config, create=False) == "missing"
    assert harness.adapter.ensure_capture(harness.session, config, create=False) == "missing"
    assert harness.capture() == "created"
    assert harness.adapter.ensure_capture(harness.session, config, create=False) == "present"


def test_drop_capture_touches_only_the_configs_own_capture(harness):
    assert harness.capture() == "created"
    other = harness.config(slot=harness.tag + "_other")
    assert harness.adapter.drop_capture(harness.session, other) == "absent"
    config = harness.config()
    assert harness.adapter.ensure_capture(harness.session, config, create=False) == "present"


# Formats 2 and 3: the PostgreSQL stream's items build units in the real spool ----------------------


def test_feed_decoded_reads_only_the_declared_keys_and_kinds():
    """spool2.DECODED_KEYS and DECODED_KINDS are the format-2/3 stream contract the interpreter
    above reads: feed_decoded (and its commit check) read no other key, and branch on no other
    kind."""
    tree = ast.parse(inspect.getsource(spool2))
    keys, kinds = set(), set()
    for fn in (n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)):
        if fn.name not in ("feed_decoded", "_commit"):
            continue
        for node in ast.walk(fn):
            if (
                isinstance(node, ast.Subscript)
                and isinstance(node.value, ast.Name)
                and node.value.id == "msg"
                and isinstance(node.slice, ast.Constant)
            ):
                keys.add(node.slice.value)
            if isinstance(node, ast.Compare) and getattr(node.left, "id", None) == "kind":
                for comparator in node.comparators:
                    if isinstance(comparator, ast.Constant):
                        kinds.add(comparator.value)
                    elif isinstance(comparator, ast.Tuple):
                        kinds |= {e.value for e in comparator.elts}
    assert keys <= set(spool2.DECODED_KEYS), keys - set(spool2.DECODED_KEYS)
    assert kinds <= set(spool2.DECODED_KINDS), kinds - set(spool2.DECODED_KINDS)
    assert set(spool2.OP_TAG) <= set(spool2.DECODED_KINDS)


def test_postgres_items_build_units_in_the_spool(private_pg_database):
    """The format-2/3 acceptance test: the PostgreSQL stream's items, fed as they are into the
    real Spool.feed_decoded, become units holding every transaction and change. A source with
    another format line replaces this with its format's acceptance test.

    Isolate the slot's database because PG13/14 can deliver empty commits from other
    sessions even for tables outside this test's publication."""
    import test_spool2 as s2

    from cdc_flight.core.log.format2 import UnitComplete

    harness = pg_harness()
    try:
        oid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
        start = started(harness)
        harness.commit(("insert", "a", {"id": 1, "v": "x"}), ("insert", "a", {"id": 2, "v": "y"}))
        harness.commit(("update", "a", {"id": 1}, {"v": "z"}))
        stream = harness.open(start)
        try:
            items = read(stream, 2)
        finally:
            stream.close()
    finally:
        harness.close()
    spool = spool2.Spool(
        s2.config(), {oid: ("id",)}, 900, "marker", binding=s2.binding(), start_lsn=0,
        clock=lambda: 0.0,
    )  # fmt: skip
    out = []
    for item in items:
        out.extend(spool.feed_decoded(item.message, item.payload))
    out.extend(spool.close())
    units = [u for u in out if isinstance(u, UnitComplete)]
    assert sum(u.member_count for u in units) == 2
    assert sum(u.event_count for u in units) == 3
    txns, _ = transactions(items)
    assert units[-1].end_lsn == txns[-1]["end"]


# Backfill's reads and the append snapshot (D2 step 4) ---------------------------------------------


def test_backfill_reads_name_a_table_by_id_until_it_is_gone(harness):
    rid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    (found,) = harness.adapter.relation_name(harness.session, rid)
    assert ".".join(found) == harness.qualified("a")
    columns = harness.adapter.columns(harness.session, rid)
    assert [c[0] for c in columns] == ["id", "v"]
    assert all(len(c) == 4 and isinstance(c[3], str) for c in columns)
    assert harness.adapter.key(harness.session, rid) == ["id"]
    assert (
        harness.adapter.row_security_refusal(harness.session, harness.qualified("a"), rid) is None
    )
    harness.drop_table("a")
    assert harness.adapter.relation_name(harness.session, rid) == []


def test_the_primary_position_moves_past_each_commit(harness):
    harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    before = harness.adapter.primary_position(harness.session)
    assert isinstance(before, core.Position)
    harness.commit(("insert", "a", {"id": 1, "v": "x"}))
    assert harness.adapter.primary_position(harness.session).lsn > before.lsn


def test_an_append_snapshot_reads_the_rows_committed_before_its_position(harness):
    needs(harness, "identity_full")  # an append table (PostgreSQL: REPLICA IDENTITY FULL)
    rid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"], identity="full")
    harness.commit(("insert", "a", {"id": 1, "v": "x"}), ("insert", "a", {"id": 2, "v": None}))
    config = harness.config()
    # The append start reads backfill's size limit (CDC_APPEND_SNAPSHOT_MAX_BYTES).
    config = SimpleNamespace(**vars(config), append_snapshot_max_bytes=1 << 30)
    assert harness.adapter.append_refusal(harness.session, config, rid) is None
    assert harness.adapter.table_refusal(harness.session, config, rid) is None
    before = harness.adapter.primary_position(harness.session)
    snap = harness.adapter.begin_snapshot(config, label=f"{harness.tag}_snap", wait=10)
    try:
        assert isinstance(snap, core.SourceSnapshot)
        assert snap.position.lsn >= before.lsn
        harness.commit(("insert", "a", {"id": 3, "v": "after"}))  # after the cut: not read
        snap.attach()
        assert snap.refusal(rid) is None
        assert snap.size(rid) >= 0
        columns = [SimpleNamespace(name="id"), SimpleNamespace(name="v")]
        namespace, name = harness.qualified("a").split(".")
        with snap.guarded(harness.session, (rid, namespace, name)):
            with snap.rows(columns, namespace, name) as cursor:
                snap.batch_timeout(10)
                rows = sorted(cursor.fetchmany(100))
        assert rows == [("1", "x"), ("2", None)]
        snap.commit()
    finally:
        snap.close()


def test_read_replica_steps_are_offered_only_by_a_kind_with_standby(harness):
    if "standby" in harness.capabilities:
        for step in ("identify", "open", "export", "replay", "server", "session_of"):
            assert callable(getattr(harness.adapter.standby, step))
        for step in ("read", "diagnostics", "adopted_warning"):  # 4c: ingest's, bootstrap's
            assert callable(getattr(harness.adapter.replica, step))
    else:
        for namespace in ("standby", "replica"):
            with pytest.raises(SourceMismatch, match="read-replica mode isn't available"):
                getattr(harness.adapter, namespace)


# Ingest's and bootstrap's reads (D2 step 4c) ----------------------------------------------------


def test_live_columns_give_position_name_type_and_count_until_the_table_is_gone(harness):
    rid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    rows = harness.adapter.live_columns(harness.session, rid)
    assert [r[1] for r in rows] == ["id", "v"]
    positions = [r[0] for r in rows]
    assert positions == sorted(positions) and len(set(positions)) == 2
    assert {r[3] for r in rows} == {2}  # the relation's column count, on every row
    harness.drop_table("a")
    assert harness.adapter.live_columns(harness.session, rid) == []  # gone: no row


def test_the_label_guard_never_raises_and_is_cores_guard(harness):
    from cdc_flight.core.ops.source_label import Guard

    assert isinstance(harness.adapter.label_guard(harness.session), Guard)


def test_the_source_binding_is_the_kinds_binding_and_an_int_major(harness):
    binding, major = harness.adapter.source_binding(harness.config())
    log_format = harness.adapter.log_format
    assert binding is None if log_format is None else isinstance(binding, log_format.binding)
    assert type(major) is int


def test_observed_captures_are_a_list_for_display(harness):
    config = harness.config()
    found = harness.adapter.observed_captures(harness.session, config.slot, config.slot, 1)
    assert isinstance(found, list)


def test_the_pgoutput_verify_inputs_are_postgresqls_only(harness):
    if harness.adapter.kind == "postgres":
        assert callable(harness.adapter.pgoutput.extensions)
    else:
        with pytest.raises(SourceMismatch, match="PostgreSQL's"):
            harness.adapter.pgoutput


def test_faults_have_k2s_shape(harness):
    faults = harness.adapter.faults
    for caught in (faults.STOPPED, faults.DRIVER_ERROR):  # what an `except` clause takes
        assert isinstance(caught, type) or all(isinstance(c, type) for c in caught)
    assert faults.recovery_conflict(ValueError(), None) is False
    assert faults.database_dropped(ValueError()) is False
    assert faults.in_use(ValueError()) is False  # since 4d: delete-source's retry-later


# Table membership's reads (D2 step 4e) ---------------------------------------------------------


def test_resolve_finds_a_table_by_name_and_its_relation_id_comes_first(harness):
    # No TOAST-capable column: PostgreSQL's validate_table refuses one without REPLICA IDENTITY FULL.
    rid = harness.create_table("a", [("id", "int"), ("n", "int")], ["id"])
    namespace, name = harness.qualified("a").split(".")
    found = harness.adapter.resolve(harness.session, namespace, name)
    assert found is not None and found[0] == rid  # core reads only found[0]
    assert harness.adapter.resolve(harness.session, namespace, "no_such_table") is None
    info = harness.adapter.validate_table(harness.session, harness.qualified("a"), found)
    assert info["oid"] == rid and list(info["keys"]) == ["id"]


def test_source_types_name_each_live_column_with_the_kinds_type_ids(harness):
    rid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    types = harness.adapter.source_types(harness.session, [rid])
    assert set(types[rid]) == {"id", "v"}
    assert all(len(pair) == 2 for pair in types[rid].values())


def test_a_keyed_table_is_refused_for_append_add_whatever_the_capture_set(harness):
    rid = harness.create_table("a", [("id", "int"), ("v", "text")], ["id"])
    namespace, name = harness.qualified("a").split(".")
    found = harness.adapter.resolve(harness.session, namespace, name)
    text = harness.adapter.append_add_refusal(
        harness.session, harness.config().publication, harness.qualified("a"), found, where=""
    )
    assert "add it keyed, not in append mode" in text
    assert isinstance(harness.adapter.captured(harness.session, harness.config().publication, rid),
                      bool)  # fmt: skip


def test_a_table_outside_the_capture_set_gets_the_owners_remedy(harness):
    """D2 step 4f: keyed add-table's text when `captured` is False. A kind that captures every
    table never reaches it."""
    rid = harness.create_table("a", [("id", "int"), ("n", "int")], ["id"])
    capture_set = harness.config().publication
    if harness.adapter.kind == "memory":  # captures every table: the remedy is never reached
        assert harness.adapter.captured(harness.session, capture_set, rid) is True
        return
    # Pure (no session): the harness's own tables are in its publication, so ask directly.
    text = harness.adapter.capture_add_remedy(capture_set, harness.qualified("a"), where="")
    assert text.startswith("not in the publication; ask the DBA to run: ")


def test_capture_objects_have_delete_sources_shape(harness):
    found = harness.adapter.capture_objects(harness.session, harness.config())
    assert {"database", "can_replicate", "slots", "publication", "heartbeat"} <= set(found)
    assert isinstance(found["slots"], dict)
    for plugin_db_active_retained in found["slots"].values():
        assert len(plugin_db_active_retained) == 4


# No production caller --------------------------------------------------------------------------


def test_the_adapter_methods_wired_in_r8_have_no_production_caller():
    """ensure_capture, drop_capture and describe exist only on the composite PostgresAdapter,
    which only core/kinds.py's registry factory imports, and nothing under src builds one yet
    (commands import the capability modules they use; test_authority pins that no command
    reaches it): this suite is their only caller."""
    importers = []
    for path in (ROOT / "src/cdc_flight").rglob("*.py"):
        if path.parts[-3:] == ("sources", "postgres", "adapter.py"):
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
            elif isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            if any(n.startswith("cdc_flight.sources.postgres.adapter") for n in names):
                importers.append(str(path.relative_to(ROOT)))
    assert importers == ["src/cdc_flight/core/kinds.py"]
