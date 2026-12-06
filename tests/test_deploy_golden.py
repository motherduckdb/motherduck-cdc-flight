"""PostgreSQL deploys don't change: every fixture's plan matches the golden generated at a base commit
(tests/deploy_golden.py, whose docstring states the regeneration policy)."""

import json
from pathlib import Path

import deploy_golden
import pytest

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = json.loads((ROOT / "tests/fixtures/deploy-golden.json").read_text())


def test_the_golden_has_exactly_one_row_per_fixture():
    # A fixture without a row, or a row without a fixture, fails: closed both ways.
    assert sorted(GOLDEN) == sorted(deploy_golden.VARIANTS)


@pytest.mark.parametrize("name", sorted(deploy_golden.VARIANTS))
def test_a_postgres_deploy_plans_byte_for_byte_as_the_golden(name):
    row = deploy_golden.plan_variant(ROOT, name)
    assert row == GOLDEN[name]


def test_the_golden_covers_every_command_and_both_install_kinds():
    commands = set().union(*(row["desired"] for row in GOLDEN.values()))
    from cdc_flight.deploy import deploy_flights as df

    assert commands == set(df.ORDER)
    # The variants differ where they should: a release, a token and the anonymous install.
    requirements = {
        GOLDEN[n]["desired"]["apply"]["requirements_txt"] for n in ("example", "token", "release")
    }
    assert len(requirements) == 3
