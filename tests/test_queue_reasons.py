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
OWN = {"refused", queue_spec.SOURCE_HELD, queue_spec.NO_PROGRESS}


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
