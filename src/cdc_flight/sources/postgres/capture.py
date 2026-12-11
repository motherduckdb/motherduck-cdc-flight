"""The PostgreSQL capture object: the logical replication slot (dev-docs/sources.md, capability
modules). Every new capture slot is created here, and the epoch path drops slots here.

A new slot is tried before it's returned. PostgreSQL (every version tested, 13 to 18) can build a slot
whose first decode fails for good with "pg_attribute catalog is missing N attribute(s) for relation OID
X" (13: "catalog is missing N attribute(s) for relid X"), when another session creates a table and
then alters it, in two transactions, while the slot is built. So create_slot decodes the new slot
once, read-only, up to the WAL position read right after it was created (where the race's changes
are), and recreates it under the same name when that decode hits the race, up to ATTEMPTS times. The
same family shows through pg_class instead: 'could not map filenode (13 to 15) / filenumber (16+)
"base/..." to relation OID', when another session creates or rewrites a table around the slot's
consistent point. A just-created slot that hits either is recreated (CREATION_WEDGE_TEXT, used only
here): no reader has used it, so nothing is lost. Elsewhere (ingest's stream, Recover slot's gate)
only the attribute wording counts as the race (race, race_message): on an established slot the
filenumber error can have other causes, and calling it the race there would point the owner at a
destructive recovery. The append copies' temporary export-snapshot slots aren't made here: they're
never decoded.
"""

import logging
import re
import time

import psycopg2
import psycopg2.errors

from cdc_flight.core.errors import SlotUnusable
from cdc_flight.core.runtime.config import quoted
from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.positions import PRIMARY, current_lsn

logger = logging.getLogger(__name__)

ATTEMPTS = 3
# Seconds to wait before recreating, times the attempt number (0.5 s, then 1 s): DDL that
# straddled the slot's consistent point gets to commit, so the next slot starts after it.
RETRY_PAUSE = 0.5
# Bounds the trial decode on a busy source; the range is a few milliseconds of WAL.
PEEK_CHANGES = 10000
# PostgreSQL's elog text (relcache.c), which is never translated; its SQLSTATE is XX000. The
# wording changed in 14: 13 says "catalog is missing 3 attribute(s) for relid 16999", 14 to 18
# say "pg_attribute catalog is missing 3 attribute(s) for relation OID 16999".
RACE_SQLSTATE = "XX000"
RACE_TEXT = re.compile(r"catalog is missing \d+ attribute\(s\) for rel(?:id|ation OID) \d+")
# The same race seen through pg_class (reorderbuffer.c's elog, also XX000, never translated): a
# committed change whose relation file has no pg_class row in the new slot's snapshot. Matched only
# for a slot create_slot just made (creation_wedge), never on an established slot.
CREATION_WEDGE_TEXT = re.compile(r'could not map file(?:node|number) "[^"]*" to relation OID')

UNUSABLE = (
    "PostgreSQL created a replication slot that can't decode (a known PostgreSQL race with "
    "concurrent DDL; this is rare), three times in a row; retry when fewer tables are being "
    "created or altered"
)


def race_message(sqlstate, primary):
    """True for PostgreSQL's decoding race: SQLSTATE XX000 with its (untranslated) elog text."""
    return sqlstate == RACE_SQLSTATE and RACE_TEXT.search(primary or "") is not None


def race(exc):
    """True when a psycopg2 error is PostgreSQL's decoding race."""
    if not isinstance(exc, psycopg2.errors.InternalError_):
        return False
    diag = getattr(exc, "diag", None)
    return race_message(RACE_SQLSTATE, (diag and diag.message_primary) or str(exc))


def creation_wedge(exc):
    """True when a just-created slot's trial decode hit the race's pg_class form (XX000 with
    CREATION_WEDGE_TEXT). Only create_slot asks: race() and race_message() don't match it."""
    if not isinstance(exc, psycopg2.errors.InternalError_):
        return False
    diag = getattr(exc, "diag", None)
    primary = (diag and diag.message_primary) or str(exc)
    return CREATION_WEDGE_TEXT.search(primary or "") is not None


def _identifier(name):
    """A publication name as pgoutput's publication_names list parses it."""
    plain = name.isascii() and name.isidentifier() and name == name.lower()
    return name if plain else '"' + name.replace('"', '""') + '"'


def trial_decode(con, name, publication, role=PRIMARY):
    """Decode slot `name` read-only (the slot doesn't advance) up to the source's current position:
    the insert position on a primary, the replay position on a standby. Raises as decoding does."""
    upto = query(con, f"SELECT {current_lsn(role)}")[0][0]
    query(
        con,
        "SELECT count(*) FROM pg_logical_slot_peek_binary_changes(%s,%s::pg_lsn,%s,"
        "'proto_version','1','publication_names',%s)",
        [name, upto, PEEK_CHANGES, _identifier(publication)],
    )


def create_slot(con, name, *, publication, role=PRIMARY):
    """Create logical slot `name` with pgoutput on `con` (autocommit), inside whatever
    statement_timeout the caller set, and return only once a trial decode of it succeeds. A slot
    that hits the decoding race is dropped and created again under the same name, up to ATTEMPTS
    times, then SlotUnusable. Any other error (QueryCanceled, DuplicateObject, ...) propagates as
    before; when it comes from the trial decode, the new slot is dropped first."""
    for attempt in range(1, ATTEMPTS + 1):
        query(con, "SELECT * FROM pg_create_logical_replication_slot(%s,'pgoutput')", [name])
        try:
            trial_decode(con, name, publication, role)
            return
        except psycopg2.Error as exc:
            attribute, unmapped = race(exc), creation_wedge(exc)
            if not _drop_after_failure(con, name) or not (attribute or unmapped):
                raise
            if attempt == ATTEMPTS:
                raise SlotUnusable(UNUSABLE) from None
            time.sleep(RETRY_PAUSE * attempt)
            if attribute:
                logger.warning(
                    "slot %s was unusable at creation (PostgreSQL decoding race); recreated", name
                )
            else:
                logger.warning(
                    "slot %s was unusable at creation (PostgreSQL decoding race: a relation file "
                    "without its catalog row); recreated",
                    name,
                )


def _drop_after_failure(con, name):
    """Drop the slot a failed trial decode left: True once it's gone (already gone is fine). A
    drop that fails otherwise (ObjectInUse, a cancel) is logged and returns False, so the caller
    re-raises the original error rather than creating the slot again."""
    try:
        drop_slot(con, name)
    except psycopg2.errors.UndefinedObject:
        pass
    except psycopg2.Error as exc:
        logger.warning(
            "slot %s failed its trial decode and couldn't be dropped (%s)", name, type(exc).__name__
        )
        return False
    return True


def drop_slot(con, name):
    """Drop slot `name`. The caller checks it's ours and inactive first."""
    query(con, "SELECT pg_drop_replication_slot(%s)", [name])


# The publication (the other capture object): membership's add-table reads and names it. Moved
# verbatim from membership (the 0.5.0 module cleanup, G2c), where add-table also had an inline copy
# of the read.
def published(pg, publication, relation_id):
    """Whether the table is in the publication."""
    return bool(
        query(
            pg,
            "SELECT 1 FROM pg_publication_rel r JOIN pg_publication p ON p.oid=r.prpubid "
            "WHERE p.pubname=%s AND r.prrelid=%s",
            [publication, relation_id],
        )
    )


def publish_statement(publication, schema, name):
    """The owner's statement that adds the table to the publication."""
    return f"ALTER PUBLICATION {quoted(publication)} ADD TABLE {quoted(schema)}.{quoted(name)};"
