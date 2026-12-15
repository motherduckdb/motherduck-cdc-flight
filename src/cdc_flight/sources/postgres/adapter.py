"""The PostgreSQL adapter (dev-docs/sources.md): the composite that satisfies the SourceAdapter
protocol, delegating to the capability modules (stream, retention, catalog, ...). Commands import
the capability modules they use, never this class, so the authority scan sees each command's real
reach (a test pins that no command reaches this module). Every method is wired since R8; the
conformance suite (tests/test_conformance.py) drives them.
"""

from cdc_flight.core.adapter import PRIMARY, LogFormat
from cdc_flight.core.log import format3
from cdc_flight.sources.postgres.types import PostgresTypes

SLOT_EXISTS = "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s"
SLOT_ACTIVE = "SELECT active FROM pg_replication_slots WHERE slot_name=%s"
# Each "schema.name" that exists, with its OID (to_regclass parses the quoted form).
RELATIONS = (
    "SELECT t.name,to_regclass(t.name)::oid::bigint FROM unnest(%s::text[]) t(name) "
    "WHERE to_regclass(t.name) IS NOT NULL"
)


class PostgresAdapter:
    kind = "postgres"
    log_format = LogFormat("postgres", format3.READABLE, format3.Binding, format3.READER)
    types = PostgresTypes()

    def connect(self, config, *, purpose):
        """ "read": reads.connect_checked; "chunks": reads.connect_snapshot (autocommit off);
        "plain": connect.connect, unchecked. Any other purpose raises ValueError."""
        from cdc_flight.sources.postgres import reads
        from cdc_flight.sources.postgres.connect import connect

        if purpose == "read":
            return reads.connect_checked(config)
        if purpose == "chunks":
            return reads.connect_snapshot(config)
        if purpose == "plain":
            return connect(config)
        raise ValueError(f"unknown connect purpose {purpose!r}")

    def identity(self, config):
        """(system_id, database_id, extra), as the core's identity check compares the source
        row: the system id (IDENTIFY_SYSTEM), the database's OID, and the timeline."""
        from cdc_flight.sources.postgres.connect import connect, query
        from cdc_flight.sources.postgres.epoch import identify

        system_id, timeline = identify(config)
        con = connect(config)
        try:
            (database_oid,) = query(
                con, "SELECT oid FROM pg_database WHERE datname=current_database()"
            )[0]
        finally:
            con.close()
        return system_id, int(database_oid), timeline

    def current_position(self, session, config):
        from cdc_flight.sources.postgres.catalog import current_position

        return current_position(session, config)

    def preflight(self, config, *, report=False, **options):
        """`report`: the Setup Flight's report mode (preflight.report): every check, nothing
        created, and a report instead of a registration."""
        if report:
            from cdc_flight.sources.postgres.preflight import report as preflight_report

            return preflight_report(config, **options)
        from cdc_flight.sources.postgres.preflight import check

        return check(config, **options)

    def tls_probe(self, host, port, ca_pem=None):
        """The Setup Flight's `reach`: TCP, the SSLRequest and a verify-full handshake, with no
        login (probe.tls_probe)."""
        from cdc_flight.sources.postgres.probe import tls_probe

        return tls_probe(host, port, ca_pem)

    def publication_drop_statement(self, publication):
        """The Setup Flight's discard: the DBA's line for the source's publication (printed)."""
        from cdc_flight.sources.postgres.capture_objects import publication_drop_statement

        return publication_drop_statement(publication)

    def slot_drop_statement(self, slot):
        """The Setup Flight's discard after a failed start: the DBA's guarded drop of the slot
        setup's preflight may have created (printed)."""
        from cdc_flight.sources.postgres.capture_objects import slot_drop_statement

        return slot_drop_statement(slot)

    def role_drop_statement(self, role):
        """The DBA's guarded drop of the default role (printed): setup's discard, and
        delete-source for a source that connects as it."""
        from cdc_flight.sources.postgres.capture_objects import role_drop_statement

        return role_drop_statement(role)

    def ensure_capture(self, session, config, *, create):
        """The run's capture object (the slot `config.slot`): "present" if it exists, else
        "created" (capture.create_slot, with its trial decode) when `create`, else "missing".
        Without `create` it only reads."""
        from cdc_flight.sources.postgres import capture
        from cdc_flight.sources.postgres.connect import query
        from cdc_flight.sources.postgres.positions import role_of

        if query(session, SLOT_EXISTS, [config.slot]):
            return "present"
        if not create:
            return "missing"
        role = role_of(config.heartbeat_writer)
        capture.create_slot(session, config.slot, publication=config.publication, role=role)
        return "created"

    def drop_capture(self, session, config):
        """Drop the config's own slot, and only it: "dropped", "absent", or "busy" (another
        session streams from it; nothing is dropped). Never takes another name."""
        from cdc_flight.sources.postgres import capture
        from cdc_flight.sources.postgres.connect import query

        found = query(session, SLOT_ACTIVE, [config.slot])
        if not found:
            return "absent"
        if found[0][0]:
            return "busy"
        capture.drop_slot(session, config.slot)
        return "dropped"

    def open_stream(self, config, *, fence, relations=None):
        """`relations` is unused: PostgreSQL's relation ids are its OIDs."""
        from cdc_flight.sources.postgres.stream import open_stream

        return open_stream(config, fence=fence)

    def retention(self, session, config, capture, confirmed):
        """The capture's health against the durable checkpoint `confirmed`: the slot's
        positions and WAL status, or SourceMismatch (lost, gone, invalidated, ahead of the
        checkpoint) or LeaseBusy (another reader is active)."""
        from cdc_flight.sources.postgres.retention import check

        return check(session, config, capture, confirmed)

    def write_marker(self, session, config, key, token):
        from cdc_flight.sources.postgres.marker import write_marker

        write_marker(session, config.heartbeat, key, token)

    def chunk_reader(self, session, table, columns, keys, types, **options):
        """The keyed chunk reader (chunks.KeyedChunks): `table` is (oid, schema, name);
        `options` its timeout_seconds and max_bytes, and a standby's replay bounds."""
        from cdc_flight.sources.postgres.chunks import KeyedChunks

        return KeyedChunks(session, table, columns, keys, types, **options)

    def describe(self, session, tables):
        """{table: facts} for each "schema.name" in `tables` that exists: its stable relation
        id (the OID), key (catalog_key's columns, or None) and live columns, from one
        catalog_facts read. A missing table is absent."""
        from cdc_flight.sources.postgres.catalog import catalog_facts
        from cdc_flight.sources.postgres.connect import query

        found = dict(query(session, RELATIONS, [list(tables)])) if tables else {}
        facts = catalog_facts(session, list(found.values()))
        return {
            table: dict(relation_id=oid, key=facts[oid]["key"], columns=facts[oid]["columns"])
            for table, oid in found.items()
            if oid in facts
        }

    def catalog_facts(self, session, relation_ids, *, keys_only=False):
        from cdc_flight.sources.postgres.catalog import catalog_facts

        return catalog_facts(session, relation_ids, keys_only=keys_only)

    # Ingest's and bootstrap's reads: each today's function (D2 step 4c) -----------------------

    def source_binding(self, config):
        from cdc_flight.sources.postgres.stream import source_binding

        return source_binding(config)

    def label_guard(self, session):
        from cdc_flight.sources.postgres.session import label_guard

        return label_guard(session)

    def live_columns(self, session, relation_id):
        from cdc_flight.sources.postgres.catalog import live_columns

        return live_columns(session, relation_id)

    def observed_captures(self, session, base, current, epoch, *, extra=(), role=PRIMARY):
        """slots.observed_slots: the current slot, any pending `<base>_e<n>` slot, and `extra`."""
        from cdc_flight.sources.postgres.slots import observed_slots

        return observed_slots(session, base, current, epoch, extra=extra, role=role)

    # Delete-source's reads and drops (D2 step 4d) --------------------------------------------

    def capture_objects(self, session, config):
        from cdc_flight.sources.postgres.capture_objects import observe_objects

        return observe_objects(session, config)

    def heartbeat_statement(self, heartbeat, source_id, publication=None):
        """The guarded statement for a source's heartbeat table (capture_objects)."""
        from cdc_flight.sources.postgres.capture_objects import heartbeat_statement

        return heartbeat_statement(heartbeat, source_id, publication)

    def heartbeat_job_unschedule(self, source_id):
        """The guarded unschedule of the source's pg_cron heartbeat job (heartbeat_job)."""
        from cdc_flight.sources.postgres.heartbeat_job import unschedule_sql

        return unschedule_sql(source_id)

    def drop_capture_object(self, session, item):
        from cdc_flight.sources.postgres.capture_objects import drop_object

        return drop_object(session, item)

    # Table membership's reads (D2 step 4e) ----------------------------------------------------

    def resolve(self, session, namespace, name):
        from cdc_flight.sources.postgres.catalog import resolve

        return resolve(session, namespace, name)

    def validate_table(self, session, name, found, **options):
        from cdc_flight.sources.postgres.catalog import validate_table

        return validate_table(session, name, found, **options)

    def captured(self, session, capture_set, relation_id):
        """capture.published: whether the table is in the publication `capture_set`."""
        from cdc_flight.sources.postgres.capture import published

        return published(session, capture_set, relation_id)

    def append_add_refusal(self, session, capture_set, table, found, *, where):
        from cdc_flight.sources.postgres.append_add import append_add_refusal

        return append_add_refusal(session, capture_set, table, found, where)

    def capture_add_remedy(self, capture_set, table, *, where):
        """The publication's ALTER PUBLICATION ... ADD TABLE (capture.publish_statement), as
        keyed add-table has always worded it (D2 step 4f)."""
        from cdc_flight.core.runtime.config import table_name
        from cdc_flight.sources.postgres.capture import publish_statement

        schema, name = table_name(table)
        return f"not in the publication; ask the DBA to run{where}: " + publish_statement(
            capture_set, schema, name
        )

    def source_types(self, session, relation_ids):
        from cdc_flight.sources.postgres.catalog import source_types

        return source_types(session, relation_ids)

    # Backfill's reads: each today's function, so the SQL text stays byte-identical ----------

    def relation_name(self, session, relation_id):
        from cdc_flight.sources.postgres.reads import relation

        return relation(session, relation_id)

    def columns(self, session, relation_id):
        from cdc_flight.sources.postgres.reads import columns

        return columns(session, relation_id)

    def key(self, session, relation_id):
        from cdc_flight.sources.postgres.reads import key

        return key(session, relation_id)

    def row_security_refusal(self, session, table, relation_id, *, named=True):
        from cdc_flight.sources.postgres.reads import row_security_refusal

        return row_security_refusal(session, table, relation_id, named=named)

    def primary_position(self, session):
        from cdc_flight.sources.postgres.reads import primary_position

        return primary_position(session)

    # The append snapshot -----------------------------------------------------------------------

    def append_refusal(self, session, config, relation_id):
        from cdc_flight.sources.postgres.snapshot import refusal

        return refusal(session, config, relation_id)

    def table_refusal(self, session, config, relation_id, columns=None, excluded=()):
        from cdc_flight.sources.postgres.snapshot import source_refusal

        return source_refusal(session, config, relation_id, columns, excluded)

    def begin_snapshot(self, config, *, label, wait):
        """A temporary slot with EXPORT_SNAPSHOT on its replication connection
        (snapshot.begin_primary): a PostgresSnapshot."""
        from cdc_flight.sources.postgres.snapshot import begin_primary

        return begin_primary(config, label, wait)

    # Namespaces --------------------------------------------------------------------------------

    @property
    def faults(self):
        from cdc_flight.sources.postgres import faults

        return faults

    @property
    def standby(self):
        from cdc_flight.sources.postgres.snapshot import Standby

        return Standby

    @property
    def replica(self):
        """PostgreSQL only, outside the protocol: read-replica mode's run reads (slots.Replica)."""
        from cdc_flight.sources.postgres.slots import Replica

        return Replica

    @property
    def pgoutput(self):
        """PostgreSQL only, outside the protocol: the format-2 binding verify's inputs (the
        extension inventory, session.extensions)."""
        from cdc_flight.sources.postgres.session import PgOutput

        return PgOutput
