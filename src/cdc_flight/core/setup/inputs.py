"""The Setup Flight's inputs, checked before any connection. Every refusal names the key, never its
value: a run's inputs stay in its run history, and a pasted password must not be repeated.

Each action has its own preview rule:
- `bootstrap`: exempt (cdc_ops, where previews and the audit live, doesn't exist yet): one real run
  with a typed confirmation, CDC_DRY_RUN blank.
- `reach` and `status`: one run, no preview.
- `draft`, `check` and `discard`: a dry run, then the real run with CDC_PREVIEW_ID (the dry run's
  run id) within 15 minutes, spent once. `discard` sends its confirmation on both runs.
- `start`: its dry run is the plan; the real run sends the dry run's confirm digest
  (CDC_CONFIRM, real run only) with its preview. CDC_DRAFT_SHA256 is optional: blank takes the
  source's latest draft.
"""

import json
import re
import uuid
from dataclasses import dataclass, field

from cdc_flight.core.actions.action_base import REQUEST_ID, InputError
from cdc_flight.core.runtime.chain import ConfigError, flag
from cdc_flight.core.setup.public import CHECKLIST_IDS

KEYS = (
    "CDC_ACTION",
    "CDC_DRY_RUN",
    "CDC_PREVIEW_ID",
    "CDC_REQUEST_ID",
    "CDC_SOURCE_ID",
    "CDC_CONFIRM",
    "CDC_ANSWERS",
    "CDC_VISIBILITY",
    "CDC_DRAFT_SHA256",
    "CDC_BACK_TO",
    "CDC_ITEMS",
)
# Per action: (required keys, optional keys, preview rule). "none": one run; "previewed": a dry run
# then a real run with its preview; "exempt": one real run (bootstrap).
ACTIONS = {
    "bootstrap": (("CDC_CONFIRM", "CDC_VISIBILITY"), (), "exempt"),
    "draft": (("CDC_SOURCE_ID", "CDC_ANSWERS"), (), "previewed"),
    "reach": (("CDC_SOURCE_ID",), (), "none"),
    "check": (("CDC_SOURCE_ID",), (), "previewed"),
    "status": ((), ("CDC_SOURCE_ID", "CDC_BACK_TO", "CDC_ITEMS"), "none"),
    "discard": (("CDC_SOURCE_ID", "CDC_CONFIRM"), (), "previewed"),
    "start": (("CDC_SOURCE_ID",), ("CDC_DRAFT_SHA256", "CDC_CONFIRM"), "previewed"),
}
SHA256 = re.compile(r"[0-9a-f]{64}")
SOURCE_ID = re.compile(r"[a-z_][a-z0-9_]{0,62}")
MAX_ANSWERS = 16 * 1024
# CDC_BACK_TO's values: the server step, by its id or by its number in docs/setup.md.
BACK_TO_SERVER = ("A", "2")


@dataclass(frozen=True)
class SetupInputs:
    action: str
    source_id: str | None = None
    dry_run: bool = False
    preview_id: str | None = None
    request_id: str | None = None
    confirm: str | None = None
    visibility: str | None = None
    answers: dict | None = field(default=None, repr=False)
    back_to: str | None = None
    items: tuple = ()
    draft_sha256: str | None = None
    supplied: tuple = ()  # the keys given, by name only (the public audit's `fields`)


def _items(text):
    """CDC_ITEMS: checklist ids, comma-separated. An unknown one is refused by its position,
    never echoed, so free text can't reach failing_items."""
    ids = tuple(part.strip() for part in text.split(","))
    for position, ident in enumerate(ids, 1):
        if ident not in CHECKLIST_IDS:
            raise InputError(f"CDC_ITEMS item {position} is not a checklist id")
    if len(set(ids)) != len(ids):
        raise InputError("CDC_ITEMS names an id twice")
    return ids


def parse(environ):
    raw = {key: environ.get(key, "") for key in KEYS}
    action = raw["CDC_ACTION"]
    if action not in ACTIONS:
        raise InputError(f"CDC_ACTION must be one of {', '.join(ACTIONS)}")
    required, optional, rule = ACTIONS[action]
    for key in KEYS[4:]:
        if key in required and raw[key] == "":
            raise InputError(f"{key} is required for {action}")
        if key not in required and key not in optional and raw[key] != "":
            raise InputError(f"{key} is not used by {action}; leave it blank")
    try:
        dry_run = flag(raw, "CDC_DRY_RUN", False)
    except ConfigError as exc:
        raise InputError(str(exc)) from None
    preview = raw["CDC_PREVIEW_ID"]
    if rule in ("exempt", "none"):
        if dry_run:
            raise InputError(f"{action} has no dry run; leave CDC_DRY_RUN blank")
        if preview:
            raise InputError(f"{action} takes no preview; leave CDC_PREVIEW_ID blank")
    elif dry_run and preview:
        raise InputError("CDC_PREVIEW_ID is not used by a dry run; leave it blank")
    elif not dry_run:
        if not preview:
            raise InputError("CDC_PREVIEW_ID is required: run a dry run first (CDC_DRY_RUN=1)")
        try:
            preview = str(uuid.UUID(preview))
        except ValueError:
            raise InputError("CDC_PREVIEW_ID must be a dry run's run id (a UUID)") from None
    request_id = raw["CDC_REQUEST_ID"]
    if request_id and not REQUEST_ID.fullmatch(request_id):
        raise InputError("CDC_REQUEST_ID must be 1-64 characters of A-Z, a-z, 0-9, _ or -")
    source = raw["CDC_SOURCE_ID"] or None
    if source is not None and not SOURCE_ID.fullmatch(source):
        raise InputError("CDC_SOURCE_ID must be a lowercase identifier")
    if len(raw["CDC_CONFIRM"]) > 200:
        raise InputError("CDC_CONFIRM is too long")
    visibility = raw["CDC_VISIBILITY"] or None
    if visibility is not None and visibility not in ("owner", "org"):
        raise InputError('CDC_VISIBILITY must be "owner" or "org"')
    answers = None
    if raw["CDC_ANSWERS"]:
        if len(raw["CDC_ANSWERS"]) > MAX_ANSWERS:
            raise InputError("CDC_ANSWERS is too long")
        try:
            answers = json.loads(raw["CDC_ANSWERS"])
        except ValueError:
            raise InputError("CDC_ANSWERS must be a JSON object") from None
        if not isinstance(answers, dict):
            raise InputError("CDC_ANSWERS must be a JSON object")
    back_to = raw["CDC_BACK_TO"] or None
    # The server step: "A" (its id) or "2" (its number in docs/setup.md), the same step.
    if back_to is not None and back_to not in BACK_TO_SERVER:
        raise InputError('CDC_BACK_TO must be "A" or "2"')
    if back_to is not None:
        back_to = "A"
    if (back_to is None) != (raw["CDC_ITEMS"] == ""):
        raise InputError("CDC_BACK_TO and CDC_ITEMS go together")
    if back_to is not None and source is None:
        raise InputError("CDC_BACK_TO needs CDC_SOURCE_ID")
    items = _items(raw["CDC_ITEMS"]) if raw["CDC_ITEMS"] else ()
    draft_sha = raw["CDC_DRAFT_SHA256"] or None
    if draft_sha is not None and not SHA256.fullmatch(draft_sha):
        raise InputError("CDC_DRAFT_SHA256 must be a draft's sha256 (64 lowercase hex)")
    if action == "start":
        # real_run_only: the dry run returns the digest; only the real run sends it.
        if dry_run and raw["CDC_CONFIRM"]:
            raise InputError("CDC_CONFIRM is sent on start's real run only; leave it blank")
        if not dry_run and not SHA256.fullmatch(raw["CDC_CONFIRM"]):
            raise InputError("CDC_CONFIRM must be the dry run's confirm digest (64 lowercase hex)")
    supplied = tuple(sorted(k for k in KEYS if raw[k] != ""))
    return SetupInputs(
        action,
        source,
        dry_run,
        preview or None,
        request_id or None,
        raw["CDC_CONFIRM"] or None,
        visibility,
        answers,
        back_to,
        items,
        draft_sha,
        supplied,
    )
