"""The errors a source adapter may raise (dev-docs/sources.md, "Errors"). Defined here, with no
imports, so the core and every adapter can use them without loading a source's code; the modules
that defined them before 0.4.0 (ingest_common, retention_common, pg_connect, mirror) re-export
them, so every existing reference is the same class.
"""


class SourceMismatch(RuntimeError):
    pass


class SlotUnusable(SourceMismatch):
    """A logical slot can't decode: PostgreSQL's catalog-snapshot race at slot creation (a table
    created and then altered in two transactions while the slot was built). Raised by slot creation
    after its trial decodes failed, and by the stream when an existing slot fails to decode."""


class HistoryDropped(RuntimeError):
    """The requested history is at or below the retention floor."""


class PreflightError(RuntimeError):
    pass


class Blocked(Exception):
    """A change that apply must not guess about; the table moves to a held state."""

    def __init__(self, state, reason, commit_lsn=None, *, code):
        # code: the hold's apply_status.hold_code (hold_codes.HOLD_CODES; checked by tests).
        super().__init__(reason)
        self.state, self.reason, self.commit_lsn, self.code = state, reason, commit_lsn, code


class InvalidCell(Blocked):
    """A captured column's value the source can't represent exactly (core.adapter's `invalid`
    cell): the change isn't logged, so the table's log has a gap from here and the hold is
    resync-only. Raised by the spool before anything of the change is hashed, charged or
    stored; it names the relation, the column and the code, never the value."""

    def __init__(self, relation_id, column, code):
        super().__init__("needs_resync", f"{code}: column {column}", code=code)
        self.relation_id, self.column = relation_id, column


class ReadFailed(RuntimeError):
    """A snapshot read the source can't complete: the generation fails with this exact text
    (backfill maps it to GenerationFailed). Raised by a chunk reader for these cases only;
    anything else (a recovery conflict, a lost connection or grant) propagates as the driver
    raised it."""


class ReadRefused(ReadFailed):
    """Row-level security stopped the read: a refusal, or a read it would filter."""


class SourceChanged(ReadFailed):
    """The source table changed under the read (a column or the table is gone). Not a
    SourceMismatch: the server and its history are the same."""


class NotStandby(ReadFailed):
    """A standby source is no longer a standby (promoted)."""


class ReplayRegressed(ReadFailed):
    """A standby's replay position went backwards: another or a rewound instance."""


class ReplayBehind(Exception):
    """The standby's replay position is below the generation's L (a lagging standby):
    the run ends `waiting_for_replay`, nothing changed. A retry, never a failure."""


class SnapshotRefused(ReadFailed):
    """The source refused an append snapshot's export or import (its replication
    connection, the exported slot): the generation fails with this text."""


class ExportWaiting(Exception):
    """A standby's exported-snapshot slot waited past its bound for the primary's
    running-xacts record: nothing was written; the run ends `waiting_for_primary` (a retry).
    Not a PreflightError: sources.postgres.standby.WaitingForPrimary is preflight's
    refusal, which the CLI reports; this one is backfill's retry."""
