"""The Setup Flight's inputs (core/setup/inputs.py): each action's keys and preview rule, checked
before any connection; a refusal names the key, never the value."""

import pytest

from cdc_flight.core.actions.action_base import InputError
from cdc_flight.core.setup.inputs import parse

PREVIEW = "0d5f7d4e-0000-4000-8000-000000000001"
HOST = "db-prod-7.example.com"


def env(**values):
    return {f"CDC_{k.upper()}": v for k, v in values.items()}


def refused(environ):
    with pytest.raises(InputError) as exc:
        parse(environ)
    return str(exc.value)


def test_bootstrap_is_one_real_run_with_its_confirmation():
    got = parse(env(action="bootstrap", confirm="BOOTSTRAP Acme", visibility="org"))
    assert (got.confirm, got.visibility, got.dry_run, got.preview_id) == (
        "BOOTSTRAP Acme",
        "org",
        False,
        None,
    )
    assert "no dry run" in refused(
        env(action="bootstrap", confirm="x", visibility="org", dry_run="1")
    )
    assert "no preview" in refused(
        env(action="bootstrap", confirm="x", visibility="org", preview_id=PREVIEW)
    )
    assert "CDC_VISIBILITY" in refused(env(action="bootstrap", confirm="x", visibility="all"))


@pytest.mark.parametrize("action", ["reach", "status"])
def test_reach_and_status_are_one_run(action):
    assert not parse(env(action=action, source_id="shop")).dry_run
    assert "no dry run" in refused(env(action=action, source_id="shop", dry_run="1"))


@pytest.mark.parametrize("action, extra", [("check", {}), ("discard", {"confirm": "DISCARD shop"})])
def test_previewed_actions_need_a_dry_run_first(action, extra):
    assert parse(env(action=action, source_id="shop", dry_run="1", **extra)).dry_run
    assert "run a dry run first" in refused(env(action=action, source_id="shop", **extra))
    got = parse(env(action=action, source_id="shop", preview_id=PREVIEW, **extra))
    assert got.preview_id == PREVIEW and not got.dry_run


def test_a_key_another_action_uses_must_be_blank():
    assert "CDC_ANSWERS is not used by reach" in refused(
        env(action="reach", source_id="shop", answers="{}")
    )
    assert "CDC_CONFIRM is not used by check" in refused(
        env(action="check", source_id="shop", dry_run="1", confirm="x")
    )


def test_status_back_to_a_takes_checklist_ids_only():
    got = parse(env(action="status", source_id="shop", back_to="A", items="wal_level,slots"))
    assert got.items == ("wal_level", "slots") and got.back_to == "A"
    message = refused(env(action="status", source_id="shop", back_to="A", items=f"slots,{HOST}"))
    assert message == "CDC_ITEMS item 2 is not a checklist id" and HOST not in message
    assert "go together" in refused(env(action="status", source_id="shop", back_to="A"))
    assert "needs CDC_SOURCE_ID" in refused(env(action="status", back_to="A", items="slots"))


def test_status_without_a_source_lists_every_setup():
    assert parse(env(action="status")).source_id is None


@pytest.mark.parametrize(
    "answers", ['{"host": "x"', '["not", "an", "object"]', "postgres://u:hunter2@h/d"]
)
def test_answers_must_be_a_json_object_and_are_never_echoed(answers):
    message = refused(env(action="draft", source_id="shop", dry_run="1", answers=answers))
    assert message == "CDC_ANSWERS must be a JSON object" and "hunter2" not in message


def test_the_supplied_keys_are_names_only():
    got = parse(env(action="draft", source_id="shop", dry_run="1", answers=f'{{"host":"{HOST}"}}'))
    assert got.supplied == ("CDC_ACTION", "CDC_ANSWERS", "CDC_DRY_RUN", "CDC_SOURCE_ID")
    assert got.answers == {"host": HOST}


def test_a_source_id_is_a_lowercase_identifier():
    assert "CDC_SOURCE_ID" in refused(env(action="reach", source_id=HOST))
