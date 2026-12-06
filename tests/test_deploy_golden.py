"""PostgreSQL deploys don't change: every fixture's plan matches the golden generated at a base commit
(tests/deploy_golden.py, whose docstring states the regeneration policy)."""

import json
from pathlib import Path

import deploy_golden
import pytest

from cdc_flight.deploy import deploy_flights as df

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = json.loads((ROOT / "tests/fixtures/deploy-golden.json").read_text())


def test_the_golden_has_exactly_one_row_per_fixture():
    # A fixture without a row, or a row without a fixture, fails: closed both ways.
    assert sorted(GOLDEN) == sorted(deploy_golden.VARIANTS)


@pytest.mark.parametrize("name", sorted(deploy_golden.VARIANTS))
def test_a_postgres_deploy_plans_byte_for_byte_as_the_golden(name):
    row = deploy_golden.plan_variant(ROOT, name)
    assert row == GOLDEN[name]


@pytest.mark.parametrize("name", sorted(deploy_golden.VARIANTS))
def test_a_deployed_postgres_source_re_plans_as_unchanged(name):
    """The golden's seeded rows: every Flight unchanged, apart from the destructive opt-out."""
    actions = set(GOLDEN[name]["seeded"]["actions"].values())
    assert actions <= {"unchanged", "opted out"}, GOLDEN[name]["seeded"]["actions"]
    assert "unchanged" in actions


@pytest.mark.parametrize("kind", [None, "postgres"])
@pytest.mark.parametrize("name", ["example", "ssh", "ca_file", "membership_role", "alerts"])
def test_a_postgres_store_kind_leaves_a_deployed_source_unchanged(name, kind):
    """An absent (pre-0.4.0, or NULL) or 'postgres' store kind re-plans exactly as the golden. The
    plan reads the store's kind through FakeMD.store_kind once deploy learns kinds (D4); today it
    reads none, so this pins the contract that change must keep."""
    src = deploy_golden.load_variant(ROOT, name)
    md, _ = deploy_golden.seeded(src)
    md.store_kind = lambda source: kind
    steps = df.plan(md, src, deploy_golden.VERSION)
    assert deploy_golden.seeded_row(src, md, steps) == GOLDEN[name]["seeded"]


def test_the_golden_covers_every_command_and_both_install_kinds():
    commands = set().union(*(row["desired"] for row in GOLDEN.values()))
    assert commands == set(df.ORDER)
    # The variants differ where they should: a release, a token and the anonymous install.
    requirements = {
        GOLDEN[n]["desired"]["apply"]["requirements_txt"] for n in ("example", "token", "release")
    }
    assert len(requirements) == 3
