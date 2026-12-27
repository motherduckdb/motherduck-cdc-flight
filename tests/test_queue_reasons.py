"""Every code the backfill queue can leave on a request has its words (alert_rules.QUEUE_REASONS),
which the alerts, the Dive, doctor and Setup's status show."""

import re
from pathlib import Path

from cdc_flight import alert_rules
from cdc_flight.core.backfill import queue_spec

SOURCES = Path(queue_spec.__file__).parent

# A generation that failed with one of these ends its request, never blocks it.
NEVER_BLOCKS = queue_spec.OBSOLETE | {queue_spec.SUPERSEDED, queue_spec.CANCELLED}
# What the queue blocks a request with itself, beyond a generation's failure code.
OWN = {"refused", queue_spec.NO_KEY, queue_spec.SOURCE_HELD, queue_spec.NO_PROGRESS}


def test_every_code_that_blocks_a_request_has_words_and_no_words_are_left_over():
    for code in queue_spec.FAILURE_CODES - NEVER_BLOCKS:
        assert queue_spec.after_failure(code, 1)[0] == "block", code
    assert set(alert_rules.QUEUE_REASONS) == queue_spec.FAILURE_CODES - NEVER_BLOCKS | OWN


def test_every_code_a_run_fails_a_generation_with_is_a_known_code():
    """A new `code="..."` in the copy paths must join FAILURE_CODES, and so get words above."""
    found = set()
    for path in SOURCES.rglob("*.py"):
        text = path.read_text()
        found |= set(re.findall(r'\bcode="([a-z_]+)"', text))
        found |= set(re.findall(r'reason_code="([a-z_]+)"', text))
    # "incompatible" asks again (retry_wait), never a blocked request.
    assert found - {"incompatible"} <= queue_spec.FAILURE_CODES | OWN, found


def test_a_refusal_for_a_missing_key_has_its_own_code():
    """Backfill's text and preflight's; anything else stays the caller's default."""
    for text in (
        "public.t has no primary key or replica identity index",
        "public.t: a primary key or replica identity index is required",
    ):
        assert queue_spec.failure_code(text, "refused") == queue_spec.NO_KEY
    assert queue_spec.failure_code("public.t: something else", "refused") == "refused"


def test_a_rebuild_refused_for_a_missing_key_says_to_wait_for_ingest():
    from cdc_flight.core.actions import action_flight

    assert action_flight._held_refusal("no_key") == (
        "the source table is held (no_key). Once it has a primary key or replica identity index, "
        "wait for the next ingest run to see it, then run this again"
    )
    assert action_flight._held_refusal("dropped") == (
        "the source table is held (dropped); see cdc-flight-tables"
    )


def test_the_missing_key_texts_are_the_ones_the_sources_raise():
    """Rewording a source's text would otherwise block the request as plain "refused"."""
    package = SOURCES.parents[1]
    backfill, preflight = queue_spec.NO_KEY_TEXTS
    assert backfill in (package / "core" / "backfill" / "backfill.py").read_text()
    assert preflight in (package / "sources" / "postgres" / "preflight.py").read_text()
