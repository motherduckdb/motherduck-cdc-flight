"""Deployed contracts the file moves of the 0.4.0 refactor (R6 onward) must not change.

A Flight's source is its stub (build_flight.stub) or, for the notifier, a self-contained build
(build_notifier.source); both are in every deploy plan's digest. Moving modules must leave them
byte-identical, so these pin them to the bytes built on main before R6. A change here is a
deliberate deploy-visible change: its own PR, with the user told the digests change.
"""

import hashlib

import pytest
from test_package_stub import BACKFILL_FLIGHT

from cdc_flight.deploy import build_flight, build_notifier

# A fixed bastion host key (public, not a secret): test_ssh_deploy's SSH generates a new key
# per import, which would make the stub bytes differ between runs.
SSH = dict(
    host="bastion.example.com",
    port=22,
    user="cdc_tunnel",
    host_key="ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAILK+PwXOJvhFSMkQ0wJu4YBXl0rNgi3mWQGzfFDe5t6x",
    secret="cdc_ssh",
)
# Changed when alert rules became per source database type (alert_rules.RULE_KIND, the alerts
# view's VERSION 3): the embedded alert_rules and alert_view differ; ops_schema and notifier are
# byte-identical. Every organization redeploys its notifier after upgrading (the release notes say so).
# Changed again after 0.4.1 when the invalid-cell hold codes (zero_date, undecodable_text) joined
# alert_rules.HOLD_KIND as needs_resync: only the embedded alert_rules differs.
# Changed again when ops_schema gained the Setup Flight's cdc_ops.setup table (TABLES_V2 and
# PER_SOURCE): only the embedded ops_schema differs, in the same 0.5.0 notifier redeploy.
# Changed again when ops_schema gained cdc_ops.schema_changes and
# ingest_runs.wal_lsn (TABLES_V2 and PER_SOURCE): only the embedded ops_schema differs; the release
# that carries them redeploys the notifier once (its release notes say so).
# Changed again in that same release when alert_rules and alert_view gained wal_time_to_loss(_page)
# and replica_feedback_off (alerts view version 4): only the embedded alert_rules and alert_view
# differ; still one notifier redeploy.
# Changed again when alert_rules gained the retype_failed hold (HOLD_KIND and HOLD_NEXT, the
# type widening's hold): only the embedded alert_rules differs.
# Changed again in 0.6.0 by alerts view version 5 (exact WAL positions, S1 without a slot name,
# the recovery next step): only the embedded alert_view differs.
# Changed again when alert_rules gained schema_followed and EVENT_RULES, alert_view its rule (alerts
# view version 6) and the notifier's digest header left event rules out of its counts.
# Changed by alerts view version 7 (audited recoveries, crashed backfills) and the notifier's retry
# margin and longer run listing; one notifier redeploy.
# Changed again in 0.6.0 when ops_schema lost the unreleased cdc_ops.backfill_lanes table: only the
# embedded ops_schema differs; still that release's one notifier redeploy.
# Changed by alerts view version 8 (the recovery next step names the one-table resync action).
# Changed by cdc_ops.backfill_runs.reason: only the embedded ops_schema differs.
# Changed by alerts view version 9 (the backfill queue's rules and cdc_ops.backfill_requests).
NOTIFIER_SOURCE_SHA256 = "3e367516f474e9d5ba13b14b43a71fe256aa691243845755f10d6f39ce13bbc1"
# Changed when the org-wide Setup Flight's stub joined (2 variants): the 37 earlier stubs are
# byte-identical.
STUBS_SHA256 = "636bfc30d8e32230e2924e95321b761f65654269221b44bf1e75bb3441260891"
STUBS_BUILT = 39
# Variants a command refuses (not its setting): pinned too, so acceptance can't drift.
STUBS_REFUSED = [
    "backfill|dropped_columns|ValueError",
    "compact|deletes|ValueError",
    "compact|dropped_columns|ValueError",
    "delete-source|deletes|ValueError",
    "delete-source|dropped_columns|ValueError",
    "epoch|deletes|ValueError",
    "epoch|dropped_columns|ValueError",
    "ingest|deletes|ValueError",
    "ingest|dropped_columns|ValueError",
    "preflight|deletes|ValueError",
    "preflight|dropped_columns|ValueError",
    "quarantine|deletes|ValueError",
    "quarantine|dropped_columns|ValueError",
    "setup|deletes|ValueError",
    "setup|dropped_columns|ValueError",
    "table-membership|deletes|TypeError",
    "table-membership|dropped_columns|TypeError",
]


def _stubs():
    """(sha256 over every accepted stub variant, count built, sorted refusals)."""
    h, built, refused = hashlib.sha256(), 0, []
    for cmd in sorted(build_flight.ENTRY):
        owners = [None]
        if cmd in build_flight.ACTION_COMMANDS:
            owners = [
                {"source_id": "probe", "backfill_flight": BACKFILL_FLIGHT},
                {
                    "source_id": "probe",
                    "backfill_flight": BACKFILL_FLIGHT,
                    "compact_flight": BACKFILL_FLIGHT,
                },
                {"source_id": "probe"},
            ]
        variants = [{}]
        if cmd in build_flight.PG_COMMANDS:
            variants += [{"pg_ca": "rds-us-east-1"}, {"ssh": SSH}]
        variants += [{"deletes": "soft"}, {"dropped_columns": "retire"}, {"logs_days": 7}]
        for kw in variants:
            for owner in owners:
                try:
                    text = build_flight.stub(cmd, "0" * 40, "0.4.0", owner, **kw)
                except Exception as exc:  # a refused variant: pinned by its type below
                    reason = type(exc).__name__
                    continue
                h.update(f"{cmd}|{sorted(kw)}|{owner}\n".encode())
                h.update(text.encode())
                built += 1
                break
            else:
                refused.append(f"{cmd}|{','.join(sorted(kw))}|{reason}")
    return h.hexdigest(), built, sorted(refused)


def test_the_built_notifier_source_is_unchanged():
    assert hashlib.sha256(build_notifier.source().encode()).hexdigest() == NOTIFIER_SOURCE_SHA256


def test_every_flight_stub_is_unchanged():
    digest, built, refused = _stubs()
    assert (digest, built, refused) == (STUBS_SHA256, STUBS_BUILT, STUBS_REFUSED)


# A non-PostgreSQL stub's kind bake: these exact lines, after its SOURCE_KIND literal. The
# import path cdc_flight.core.kinds and its bake/baked are a deployed contract: a stub deployed
# with them must keep resolving. (build_flight emits them for a non-PostgreSQL kind only.)
KIND_BAKE_LINES = "from cdc_flight.core import kinds\n\nkinds.bake(SOURCE_KIND)\n"


def test_a_baked_source_kind_resolves_through_core_kinds(monkeypatch):
    from cdc_flight.core import kinds

    monkeypatch.setattr(kinds, "_baked", None)
    assert callable(kinds.bake) and callable(kinds.baked)
    namespace = {}
    exec(compile("SOURCE_KIND = 'postgres'\n" + KIND_BAKE_LINES, "<stub>", "exec"), namespace)
    assert kinds.baked() == "postgres"
    monkeypatch.setitem(kinds.KINDS, "other", kinds.KINDS["postgres"])  # a registered second name
    with pytest.raises(kinds.SourceMismatch, match="already baked as 'postgres'"):
        exec(compile("SOURCE_KIND = 'other'\n" + KIND_BAKE_LINES, "<stub>", "exec"), {})


# The alerts view's SQL (its create statement) at each VERSION. install() replaces a stored view
# only when VERSION is newer, so a change to the view's SQL without a higher VERSION would never
# reach a deployed view: this fails until VERSION is raised and its digest added. An entry is never
# edited once released, so a re-pin at an old VERSION shows as a changed line here.
ALERTS_VIEWS = {
    5: "240e56af0ea242925f889abf16d54a39d8658b9e1a5db95b6671e09ca67d484f",
    6: "3c0f8499aab7a072031b01025dc412c14b802a4bf144919d15ff1bf561d4a467",
    7: "3ac38f906c624813837b7e985f31273f85d6063b0aadcc1c68b99e6b728f201a",
    8: "c2da1138e275643183d0f35205523c5c1dd3716ea9fb95252e7840523af56cf2",
    9: "ca2a73fa0efd4d93edda8c06bd8a3847f2ed79339a0fc4fe6704af1820eaa3ea",
    10: "2574d0d96a23994bd143fc6b93a21e9da055b4b7f9232adb98eab842ec8f7eb9",
    11: "531f0c030ac698c4a9a00e73babb94ead767e41acbf952d8ca857425a4a2a141",
    12: "da78a82c40e3000b2bb11e052d7a6a0c964c75d430e901a5aa067838244b0913",
    13: "b446e2c3f62394748216963cfc461b83c5aa84b198a293cdbcc380c2779f3fad",
}


def test_the_alerts_view_sql_changes_only_with_its_version():
    from cdc_flight import alert_view

    digest = hashlib.sha256(alert_view.create_statement().encode()).hexdigest()
    assert alert_view.VERSION == max(ALERTS_VIEWS)
    assert digest == ALERTS_VIEWS[alert_view.VERSION]
