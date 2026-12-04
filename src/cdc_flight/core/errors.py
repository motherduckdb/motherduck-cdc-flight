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
