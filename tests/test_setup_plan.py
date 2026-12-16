"""Setup's approval digest and public plan lines (core/setup/plan_text.py)."""

import pytest

from cdc_flight.core.setup import plan_text

COMMANDS = [
    "preflight", "ingest", "apply", "backfill", "compact",
    "table-action", "table-membership", "quarantine", "epoch", "delete-source",
]  # fmt: skip


def test_roles_read_as_the_dive_names_them():
    # The same labels as dive/src/leftover.test.ts.
    assert [plan_text.role(c) for c in COMMANDS] == [
        'the "Preflight" Flight', 'the "Ingest" Flight', 'the "Apply" Flight',
        'the "Backfill" Flight', 'the "Compact" Flight', 'the "Table action" Flight',
        'the "Table membership" Flight', 'the "Quarantine" Flight', 'the "Epoch" Flight',
        'the "Delete source" Flight',
    ]  # fmt: skip


def test_the_wrapper_digest_binds_each_input():
    base = ("plan", "draft", "script", "owner")
    d = plan_text.wrapper_digest(*base)
    assert d == plan_text.wrapper_digest(*base) and len(d) == 64
    for i in range(4):
        other = list(base)
        other[i] += "x"
        assert plan_text.wrapper_digest(*other) != d
    # A newline can't move a value from one field to the next.
    with pytest.raises(ValueError, match="draft_sha256"):
        plan_text.wrapper_digest("plan", "a\nb", "script", "owner")
    with pytest.raises(ValueError, match="owner"):
        plan_text.wrapper_digest("plan", "draft", "script", "")


def test_plan_lines():
    steps = [
        {"command": "preflight", "name": "cdc-shop-preflight", "action": "unchanged", "fields": []},
        {"command": "ingest", "name": "cdc-shop-ingest", "action": "create", "fields": []},
        {
            "command": "apply",
            "name": "cdc-shop-apply",
            "action": "update",
            "fields": ["source_code"],
        },
    ]
    lines = plan_text.plan_lines(
        steps=steps,
        slot="md_cdc_shop",
        ingest_cron="*/3 * * * *",
        backfills=[("public.orders", 1200000, False), ("public.events", None, True)],
        rls_opt_in=["public.shared"],
        check=[
            {"id": "wal_level", "ok": True, "value": "logical"},
            {"id": "slots", "ok": False, "value": "0/10"},
        ],
        deploy_file="deploy file: first apply stores revision 1",
    )
    assert lines == [
        'flight: the "Preflight" Flight: unchanged',
        'flight: the "Ingest" Flight: create (schedule */3 * * * *, on after preflight)',
        'flight: the "Apply" Flight: update: source_code',
        "slot: creates the slot md_cdc_shop, which holds WAL until the ingest Flight reads it",
        "backfill: 1. public.orders (about 1,200,000 rows), 2. public.events, deferred",
        "rls: public.shared: every row is mirrored (opted in)",
        "check: wal_level logical; slots 0 of 10 free (not ok)",
        "deploy_file: deploy file: first apply stores revision 1",
    ]
    # A Flight's name never appears: only its role.
    assert not any("cdc-shop-" in line for line in lines)
    for line in lines:
        assert line.split(": ", 1)[0] in plan_text.KINDS


def test_plan_lines_carry_changes_and_warnings():
    w3 = (
        "these Flights read only a password from the Flights secret cdc_shop_pg (key PASSWORD): "
        "set it before the first run"
    )
    steps = [
        {"command": "preflight", "name": "cdc-shop-preflight", "action": "create", "fields": [], "warnings": [w3]},
        {"command": "apply", "name": "cdc-shop-apply", "action": "update", "fields": ["source_code"],
         "changes": ["run logs 7 days -> off"]},
    ]  # fmt: skip
    lines = plan_text.plan_lines(steps=steps, slot=None, ingest_cron="*/3 * * * *", backfills=[])
    assert lines == [
        f'flight: the "Preflight" Flight: create; warning: {w3}',
        'flight: the "Apply" Flight: update: source_code (run logs 7 days -> off)',
    ]


def test_a_read_replicas_check_line_reads_in_words():
    """Drill3's check line, in words: no "None", and counts say free or ready (the user's
    approved wording, 2026-12-16)."""
    check = [
        dict(id="version", ok=True, value="17"), dict(id="encoding", ok=True, value="UTF8"),
        dict(id="wal_level", ok=True, value="logical"), dict(id="replica", ok=True, value=None),
        dict(id="feedback", ok=True, value="on"), dict(id="endpoint", ok=True, value=None),
        dict(id="upstream_slot", ok=True, value=None), dict(id="wal_cap", ok=True, value="5GB"),
        dict(id="slots", ok=True, value="20/20"), dict(id="senders", ok=True, value="35/35"),
        dict(id="slot_leftover", ok=True, value=None), dict(id="tables", ok=True, value="2/2"),
        dict(id="heartbeat", ok=True, value="fresh"), dict(id="rehearsal", ok=True, value=None),
        dict(id="egress", ok=True, value="match"),
    ]  # fmt: skip
    lines = plan_text.plan_lines(
        steps=[], slot=None, ingest_cron="*/3 * * * *", backfills=[], check=check
    )
    assert lines == [
        "check: version 17; encoding UTF8; wal_level logical; replica ok; feedback on; endpoint ok; "
        "upstream_slot ok; wal_cap 5GB; slots 20 of 20 free; senders 35 of 35 free; slot_leftover ok; "
        "tables 2 of 2 ready; heartbeat fresh; rehearsal ok; egress match"
    ]
    assert plan_text.check_word(dict(id="rehearsal", ok=False, value=None)) == "rehearsal (not ok)"
    assert plan_text.check_word(dict(id="tables", ok=False, value="1/2")) == (
        "tables 1 of 2 ready (not ok)"
    )
