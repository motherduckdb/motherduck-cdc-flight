"""alert_rules: the hold-code and run-status maps against their sources (hold_codes, the
Dive), and the action labels the next steps name against the Dive's actions."""

import json
import re
from pathlib import Path

from cdc_flight import alert_rules
from cdc_flight.core.ops.hold_codes import HOLD_CODES

ROOT = Path(__file__).resolve().parents[1]
QUERIES = (ROOT / "dive/src/queries.ts").read_text()
ACTIONS = (ROOT / "dive/src/actions.ts").read_text()
AGENT = (ROOT / "dive/src/agent.ts").read_text()
SNAPSHOT = json.loads((ROOT / "dive/queries.snapshot.json").read_text())


def test_every_hold_code_has_a_kind_and_a_next_step():
    assert set(alert_rules.HOLD_KIND) == set(HOLD_CODES)
    assert set(alert_rules.HOLD_NEXT) == set(HOLD_CODES)


def test_the_hold_kinds_are_the_dives():
    assert alert_rules.HOLD_KIND == SNAPSHOT["hold_code_kind"]


def _status_health_ts():
    body = QUERIES.split("export const STATUS_HEALTH", 1)[1].split("\n};", 1)[0]
    out = {}
    for flight, inner in re.findall(r"\n  (\w+): \{(.*?)\}", body, re.S):
        out[flight] = dict(re.findall(r"(\w+): '(\w+)'", inner))
    return out


def test_the_status_health_is_the_dives():
    parsed = _status_health_ts()
    assert set(parsed) == {"ingest", "apply", "backfill", "compaction"}
    assert alert_rules.STATUS_HEALTH == parsed


def test_next_steps_name_only_real_actions():
    """Each quoted name before "action" is a Dive action label, or the owner-facing name of
    an agent-only action (DEVELOPING.md: name actions by their quoted label)."""
    labels = set(re.findall(r"label: '([^']+)'", ACTIONS))
    # The actions without a Dive button keep the label the agent gives them (agent.ts).
    owner_label = AGENT.split("const OWNER_LABEL", 1)[1].split("};", 1)[0]
    labels |= set(re.findall(r"'[a-z-]+': '([^']+)'", owner_label))
    assert {"Confirm type change", "Start first copy"} <= labels
    named = set()
    for text in alert_rules.HOLD_NEXT.values():
        named |= set(re.findall(r'"([^"]+)" action', text))
        # Nothing quoted that isn't an action name, and no internal action names.
        assert not re.search(r"\b(map-columns|accept-types|start-from-log|resync-all)\b", text)
    assert named and named <= labels, named - labels


def test_rules_are_well_formed():
    for rule, (severity, threshold, unit) in alert_rules.RULES.items():
        assert re.fullmatch(r"[a-z_]+", rule)
        assert severity in (alert_rules.PAGE, alert_rules.NOTIFY, alert_rules.DIGEST)
        assert (threshold is None) == (unit is None)
        assert threshold is None or threshold >= 0


def test_the_docs_list_every_rule_with_its_severity():
    text = (ROOT / "docs/alerting.md").read_text()
    rows = dict(re.findall(r"^\| `([a-z_]+)` \| (page|notify|digest) \|", text, re.M))
    assert rows == {r: s for r, (s, _, _) in alert_rules.RULES.items()}


def test_not_started_names_the_start_first_copy_action():
    """A not-started table is already enabled: its first copy is what's missing."""
    assert '"Start first copy" action' in alert_rules.HOLD_NEXT["not_started"]


def test_per_type_rules_name_real_rules_and_registered_type_names():
    """RULE_KIND spells the type names out (this module imports nothing): they must be the
    registries' spellings, and DEFAULT_KIND is what a NULL source_kind means everywhere."""
    from cdc_flight.core import kinds
    from cdc_flight.core.log import formats

    assert set(alert_rules.RULE_KIND) <= set(alert_rules.RULES)
    assert set(alert_rules.RULE_KIND.values()) <= set(formats.kinds())
    assert alert_rules.DEFAULT_KIND == kinds.POSTGRES == kinds.of_store(None).name
    assert set(alert_rules.RULE_KIND) == {
        "wal_retained",
        "wal_retained_bytes",
        "slot_lost",
        "wal_time_to_loss",
        "wal_time_to_loss_page",
        "replica_feedback_off",
    }


def test_a_rule_applies_to_its_own_type_and_a_neutral_rule_to_every_type():
    assert alert_rules.applies("slot_lost", "postgres")
    assert not alert_rules.applies("slot_lost", "mysql")
    assert alert_rules.applies("new_epoch", "mysql") and alert_rules.applies(
        "recovery_stuck", "mysql"
    )
    assert all(alert_rules.applies(r, "postgres") for r in alert_rules.RULES)
