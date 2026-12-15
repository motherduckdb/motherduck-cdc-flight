"""core/setup/public.py, the only path from a setup run to cdc_ops: every value is rebuilt from a
closed vocabulary or a checked shape. A host, database, user, address or free text never passes,
in any field."""

import json

import pytest

from cdc_flight.core.setup import public
from cdc_flight.core.setup.public import PublicValueError

HOST = "db-prod-7.cluster-abc.us-east-1.rds.amazonaws.com"
SECRETS = (HOST, "10.1.2.3", "shopdb", "replicator", "hunter2", "postgres://u:p@h/d")

GOOD = dict(
    stop="b_database",
    state="waiting",
    code="check_failed",
    next_actor="dba",
    next_cli="cdc-flight-deploy setup check --source shop",
    secret_name="cdc_shop_pg",
    secret_present=True,
    org_slug="acme",
    reach=dict(tcp=True, tls=True, name_match=True),
    check=[
        dict(id="wal_level", ok=True, value="logical"),
        dict(id="slots", ok=True, value="8/10"),
        dict(id="slot_leftover", ok=False, value="exists"),
        dict(id="rehearsal", ok=False, value=None),
        dict(id="egress", ok=True, value="match"),
    ],
    failing_items=["slots"],
    release="0.5.0",
)


def test_a_good_body_round_trips():
    body = public.body(None, GOOD, at="2026-12-10 20:00:00+00")
    assert body["v"] == 1 and body["stop"] == "b_database"
    assert body["check"] == GOOD["check"]
    assert set(body) == {"v", *public.BODY_FIELDS}


def test_registered_passes_through_and_defaults_to_false():
    assert public.body(None, GOOD, at="t")["registered"] is False
    later = public.body(None, dict(GOOD, registered=True), at="t")
    assert public.body(later, dict(stop="failed", state="failed"), at="t")["registered"] is True


def test_ca_label_is_one_of_the_provider_names():
    assert public.body(None, dict(GOOD, ca_label="Supabase"), at="t")["ca_label"] == "Supabase"
    assert public.body(None, GOOD, at="t")["ca_label"] is None
    with pytest.raises(PublicValueError):
        public.body(None, dict(GOOD, ca_label=HOST), at="t")


def test_an_unknown_field_is_dropped_never_copied():
    body = public.body(None, dict(GOOD, host=HOST, answers={"host": HOST}), at="t")
    assert HOST not in json.dumps(body)


@pytest.mark.parametrize(
    "field, value",
    [
        ("stop", HOST),
        ("state", HOST),
        ("code", HOST),
        ("next_actor", HOST),
        ("next_cli", f"psql -h {HOST}"),
        ("next_cli", f"cdc-flight-deploy setup check --source {HOST}"),
        ("secret_name", HOST),
        ("org_slug", "acme corp"),
        ("release", HOST),
        ("failing_items", [HOST]),
        ("failing_items", ["wal_level", "free text from a person"]),
        ("reach", dict(tcp=HOST, tls=True, name_match=True)),
        ("check", [dict(id="wal_level", ok=True, value=HOST)]),
        ("check", [dict(id="slots", ok=True, value="10.1.2.3")]),
        ("check", [dict(id="egress", ok=True, value="10.1.2.3")]),
        ("check", [dict(id="host", ok=True, value="x")]),
        ("check", [dict(id="rehearsal", ok=False, value="refused: shopdb.public.t")]),
        ("check", [dict(id="tables", ok="yes", value="1/2")]),
        ("progress", dict(backfills=["shopdb"])),
    ],
)
def test_a_value_of_the_wrong_shape_refuses_naming_the_field_only(field, value):
    with pytest.raises(PublicValueError) as refused:
        public.body(None, dict(GOOD, **{field: value}), at="t")
    for secret in SECRETS:
        assert secret not in str(refused.value)


def test_the_audit_inputs_carry_names_never_values():
    inputs = public.audit_inputs("draft", "shop", ["CDC_SOURCE_ID", "CDC_ANSWERS"])
    assert inputs == dict(action="draft", source_id="shop", fields=["CDC_ANSWERS", "CDC_SOURCE_ID"])
    with pytest.raises(PublicValueError):
        public.audit_inputs("draft", "shop", [f'{{"host": "{HOST}"}}'])


def test_the_audit_result_keeps_its_fixed_keys_only():
    full = dict(
        status="done",
        action="check",
        code="check_ok",
        run_id="0d5f7d4e-0000-4000-8000-000000000001",
        detail=f"connected to {HOST}",
        observed={"client_addr": "10.1.2.3"},
        full={"tables": []},
    )
    out = public.audit_result(full, stop="c_approval", state="waiting")
    assert out == dict(
        status="done",
        action="check",
        stop="c_approval",
        state="waiting",
        code="check_ok",
        preview_id="0d5f7d4e-0000-4000-8000-000000000001",
    )


def test_only_starts_dry_run_carries_confirm_and_plan_lines():
    full = dict(
        status="would",
        action="start",
        code="plan_ready",
        run_id="0d5f7d4e-0000-4000-8000-000000000002",
        confirm="a" * 64,
        plan_lines=['flight: "Ingest" Flight: create'],
    )
    out = public.audit_result(full)
    assert out["confirm"] == "a" * 64 and out["plan_lines"] == full["plan_lines"]
    with pytest.raises(PublicValueError):
        public.audit_result(dict(full, plan_lines=[f"host: {HOST}"]))
    assert "confirm" not in public.audit_result(dict(full, action="check", code="check_ok"))


def test_progress_carries_only_a_bool_for_the_flights():
    """start's full result lists the Flights by role; the public body says only whether they're
    deployed, so no name of any kind reaches it from there."""
    shown = public.progress(dict(flights=[HOST, "ingest"], slot=True))
    assert shown["flights"] is True and HOST not in str(shown)
    assert public.progress(dict(flights=[]))["flights"] is False


def test_the_body_carries_the_setups_mode():
    from cdc_flight.core.setup import public

    base = dict(stop="a_server", state="waiting", next_actor="admin")
    assert public.body({}, base, at="t")["mode"] == "primary"  # a body from before the field
    assert public.body({}, dict(base, mode="replica"), at="t")["mode"] == "replica"
    assert public.body(dict(mode="replica"), base, at="t")["mode"] == "replica"  # kept
    with pytest.raises(public.PublicValueError):
        public.body({}, dict(base, mode="standby"), at="t")
    for code in ("start_failed_waiting_for_primary", "start_failed_slot_wait_short"):
        assert (
            public.body({}, dict(base, stop="failed", state="failed", code=code), at="t")["code"]
            == code
        )
