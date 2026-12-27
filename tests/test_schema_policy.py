"""The schema policy settings and their gate (schema_policy.py), on local stores.

Nothing here changes what apply does with a schema change: the settings are stored and
resolved, and the gate (releases.SCHEMA_FOLLOW) is read, so the readers that follow a
widening or a rename can use them. Here:
- the module: modes, the baked default, a table's setting over the source's;
- the gate: the stamp is SCHEMA_FOLLOW, and schema_follow_ready needs every log reader;
- apply's state: the table's settings, the effective modes, and the gate in head();
- the "Change schema policy" action (set-schema-policy): its previews, refusals and real
  runs, with the approved strings.
"""

import itertools

import pytest
from test_soft_deletes import Source
from test_sql_fold_e2e import TABLE, I

from cdc_flight.core.apply import schema_policy
from cdc_flight.core.backfill import table_actions
from cdc_flight.core.ops import releases
from cdc_flight.core.runtime.config import ApplyConfig

RUNS = itertools.count(1)
CLOSED = "; takes effect once every Flight runs a release that follows schema changes"
OPEN = "; takes effect at the next apply run"


@pytest.fixture
def baked():
    """schema_policy's baked defaults, restored after the test."""
    saved = dict(schema_policy._baked)
    schema_policy._baked.clear()
    yield schema_policy._baked
    schema_policy._baked.clear()
    schema_policy._baked.update(saved)


@pytest.fixture
def source(tmp_path):
    made = []

    def make(**kw):
        path = tmp_path / str(len(made))
        path.mkdir()
        made.append(Source(path, **kw))
        made[-1].commit(I("1", "x", "y"))
        made[-1].apply()
        return made[-1]

    yield make
    for s in made:
        s.close()


def action(s, value, *, dry_run=True, confirm=None):
    return table_actions.set_schema_policy(
        s.side.apply,
        TABLE,
        run_id=f"act{next(RUNS)}",
        actor="tester",
        schema_policy=value,
        dry_run=dry_run,
        confirm=confirm,
    )


def follow(s):
    """Every log reader at SCHEMA_FOLLOW, as a build that follows schema changes records it."""
    for command in releases.LOG_READERS:
        s.side.log.execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard,not_deployed_by=NULL,not_deployed_at=NULL",
            [command, releases.SCHEMA_FOLLOW],
        )
    return s


def state(s):
    apply = s.side.apply
    relation_id, _ = apply.registered(TABLE)
    return apply.state(relation_id)


# The module ------------------------------------------------------------------------------


def test_the_modes_defaults_and_a_tables_setting_over_the_sources(baked):
    assert schema_policy.MODES == {
        "type_widening": ("in_place", "hold"),
        "table_renames": ("follow", "hold"),
    }
    assert schema_policy.source_default("type_widening") == "in_place"
    assert schema_policy.source_default("table_renames") == "follow"
    assert schema_policy.effective("type_widening", None) == "in_place"
    assert schema_policy.effective("type_widening", None, "hold") == "hold"  # the source's
    assert schema_policy.effective("type_widening", "in_place", "hold") == "in_place"  # the table's
    schema_policy.bake("table_renames", "hold")
    schema_policy.bake("table_renames", "hold")  # the same again: a no-op
    assert schema_policy.effective("table_renames", None) == "hold"
    assert schema_policy.effective("type_widening", None) == "in_place"  # each its own
    with pytest.raises(schema_policy.SchemaPolicyError, match="already baked as 'hold'"):
        schema_policy.bake("table_renames", "follow")
    with pytest.raises(schema_policy.SchemaPolicyError, match="must be one of in_place, hold"):
        schema_policy.bake("type_widening", "follow")
    with pytest.raises(schema_policy.SchemaPolicyError, match="unknown schema policy"):
        schema_policy.check("deletes", "hard")


def test_an_apply_config_takes_only_the_modes():
    assert ApplyConfig("s", ("public.t",), type_widening="hold").type_widening == "hold"
    with pytest.raises(ValueError, match="type_widening must be in_place or hold"):
        ApplyConfig("s", ("public.t",), type_widening="follow")
    with pytest.raises(ValueError, match="table_renames must be follow or hold"):
        ApplyConfig("s", ("public.t",), table_renames="in_place")


# The gate --------------------------------------------------------------------------------


def test_the_stamp_includes_schema_follow_and_the_gate_needs_every_log_reader():
    """This build follows both widenings (apply) and renames (membership's follow-rename), so
    every log reader records a level past SCHEMA_FOLLOW, and a source every one of them runs
    opens the gate."""
    assert schema_policy.SCHEMA_FOLLOW == releases.SCHEMA_FOLLOW == 9
    assert releases.SCHEMA_FOLLOW > releases.SOFT_DELETES
    assert set(releases.STAMP.values()) == {releases.FIRST_COPY_INTENT}
    assert releases.FIRST_COPY_INTENT == 11 > releases.QUEUE == 10
    today = [{"c": c, "g": g, "n": None} for c, g in releases.STAMP.items()]
    assert releases.schema_follow_ready(today)
    at = [{"c": c, "g": releases.SCHEMA_FOLLOW, "n": None} for c in releases.LOG_READERS]
    assert releases.schema_follow_ready(at)
    one_older = [dict(at[0], g=releases.SOFT_DELETES), *at[1:]]
    assert not releases.schema_follow_ready(one_older)
    assert not releases.schema_follow_ready(at[1:])  # one reader unrecorded
    declared = [dict(at[0], g=None, n="owner"), *at[1:]]  # declared not deployed
    assert releases.schema_follow_ready(declared)
    assert releases.deletes_ready(at)  # the levels are cumulative


# Apply's state ---------------------------------------------------------------------------


def test_apply_reads_the_tables_settings_the_source_default_and_the_gate(source):
    s = source(type_widening="hold")
    current = state(s)
    assert (current["type_widening"], current["table_renames"]) == (None, None)
    assert (current["widening_mode"], current["renames_mode"]) == ("hold", "follow")
    assert current["schema_follow"] is False  # only head() reads the gate
    assert s.side.apply.head(TABLE)["current"]["schema_follow"] is True  # this build's stamp
    closed = source(stamped=False)
    assert closed.side.apply.head(TABLE)["current"]["schema_follow"] is False


# The action ------------------------------------------------------------------------------


def test_the_action_previews_and_sets_type_widening_with_the_approved_strings(source):
    s = follow(source())
    literal = f"SET SCHEMA POLICY {TABLE} type_widening=hold"
    would = action(s, "type_widening=hold")
    assert would.status == "would"
    assert (
        would.detail
        == f"{TABLE}: type widening hold from now on; it follows this table's setting{OPEN}"
    )
    assert would.next_steps == [f"type exactly: {literal}"]
    assert would.observed["type_widening"] == "default"
    assert would.observed["table_renames"] == "default"
    assert would.observed["confirm"] == literal
    assert (
        action(s, "type_widening=hold", dry_run=False, confirm="SET SCHEMA POLICY x").status
        == "refused"
    )
    assert state(s)["type_widening"] is None
    done = action(s, "type_widening=hold", dry_run=False, confirm=literal)
    assert done.status == "done" and done.detail == would.detail
    current = state(s)
    assert (current["type_widening"], current["widening_mode"]) == ("hold", "hold")
    assert current["table_renames"] is None  # the other setting is untouched
    (audit,) = s.side.apply.execute(
        "SELECT detail FROM {m}runs WHERE status='set-schema-policy'"
    ).fetchone()
    assert audit == f"{literal} by tester"
    already = action(s, "type_widening=hold")
    assert already.status == "already"
    assert already.detail == f"{TABLE}'s type widening is already hold"
    back = action(s, "type_widening=default")
    assert back.detail == (
        f"{TABLE}: type widening in_place from now on; it follows this source's default{OPEN}"
    )
    confirm = f"SET SCHEMA POLICY {TABLE} type_widening=default"
    assert action(s, "type_widening=default", dry_run=False, confirm=confirm).status == "done"
    assert state(s)["type_widening"] is None


def test_the_action_sets_table_renames_and_says_when_the_gate_is_closed(source):
    s = source(stamped=False, table_renames="hold")
    would = action(s, "table_renames=follow")
    assert would.detail == (
        f"{TABLE}: table renames follow from now on; it follows this table's setting{CLOSED}"
    )
    literal = f"SET SCHEMA POLICY {TABLE} table_renames=follow"
    assert action(s, "table_renames=follow", dry_run=False, confirm=literal).status == "done"
    current = state(s)
    assert (current["table_renames"], current["renames_mode"]) == ("follow", "follow")
    already = action(s, "table_renames=follow")
    assert already.detail == f"{TABLE}'s table renames are already follow"
    # The source's default (hold) is what "default" means here.
    assert action(s, "table_renames=default").detail == (
        f"{TABLE}: table renames hold from now on; it follows this source's default{CLOSED}"
    )


def test_a_preview_binds_both_settings(source):
    """The preview's decision fields include both stored settings: a change to either
    between the dry run and the real run spends the preview."""
    from cdc_flight.core.actions.action_flight import DECISION_FIELDS

    s = source()
    assert {"type_widening", "table_renames"} <= set(DECISION_FIELDS["set-schema-policy"])
    observed = action(s, "table_renames=hold").observed
    assert {"type_widening", "table_renames"} <= set(observed)
