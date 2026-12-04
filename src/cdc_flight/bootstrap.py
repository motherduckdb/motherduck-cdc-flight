"""Explicit v2 setup; existing control clients use runtime.open_log without PG I/O."""

# A new source's change log is format 3 from its first unit (dev-docs/log-format.md,
# format 3): the format needs no gate (an older Flight refuses the new store). The store has
# no release levels yet, so the default-identity check reads the deployed Flights instead
# (deployed(), releases.deployed_levels) and the first registration records them.
import importlib.metadata

import duckdb

from cdc_flight.core.apply.attach import LocalStore, attach_motherduck
from cdc_flight.core.log.format3 import Binding, UnitConfig
from cdc_flight.core.log.ingest_common import SourceMismatch
from cdc_flight.core.ops.releases import deployed_levels, identity_default_from
from cdc_flight.core.runtime import distribution
from cdc_flight.core.runtime.config import quoted
from cdc_flight.core.runtime.runtime import _catalog, _configured, open_log


def source_binding(config):
    """Observe the actual replication session, before streaming or provisioning."""
    from cdc_flight.core.log.format2 import OUTPUT_SETTINGS
    from cdc_flight.sources.postgres.preflight import connect, connection_options, query
    from cdc_flight.sources.postgres.replication import ReplicationStream

    regular = connect(config)
    replication = None
    try:
        replication = ReplicationStream(connection_options(config))
        settings = tuple((name, replication.show(name)) for name in OUTPUT_SETTINGS)
        extensions = tuple(
            query(regular, "SELECT extname,extversion FROM pg_extension ORDER BY extname")
        )
        major = int(replication.show("server_version_num")) // 10000
        return Binding(config.source_id, settings, extensions), major
    finally:
        if replication is not None:
            replication.close()
        regular.close()


# The stages check() reports after its rehearsal's last one (the objects node).
OBJECT_STAGES = frozenset({"objects_missing", "after_objects_created", "after_objects_present"})


def deployed(con, config, ops_database):
    """releases.deployed_levels for a new source, from cdc_ops.flights (`ops_database`;
    None, a local store or no such table: nothing deployed, so the gate stays closed)."""
    if not ops_database:
        return {}, [], False
    try:
        if not attach_motherduck(con, config.database, ops_database):
            return {}, [], False
        rows = con.execute(
            f"SELECT command,flight_id,package_version FROM {quoted(ops_database)}.main.flights "
            "WHERE source_id=?",
            [config.source_id],
        ).fetchall()
    except (LocalStore, duckdb.Error):
        return {}, [], False
    return deployed_levels(rows, importlib.metadata.version(distribution.NAME))


def bootstrap_log(con, config, *, create_objects=False, fault=None, ops_database=None):
    """Return (log, SourceInfo) using the same factory for CLI and embedding clients.

    Refuse legacy metadata before any PostgreSQL I/O. For a fresh store, observe
    the replication binding first, initialize a durable bootstrap marker before
    provisioning, then register at the slot's actual position. Ownership flags
    commit atomically with registration. An incomplete bootstrap refuses on retry,
    requiring an explicit recreation/object inspection rather than silently
    adopting an object another initializer may have created.

    External mode (a standby) is the exception: its rehearsal creates the slot, under
    the bounded wait, before the marker, so a wait that runs out leaves nothing behind
    and is retryable. A run that stops between that slot and the
    marker leaves a slot the retry reuses without owning it (reported with its drop).
    """
    from cdc_flight.sources.postgres.preflight import check
    from cdc_flight.sources.postgres.standby import adopted_slot_warning

    fault = fault or (lambda stage: None)
    rehearsed = None
    catalog = _catalog(con, config)
    if catalog and "protocol_v2" not in catalog:
        raise SourceMismatch("format 2 requires a fresh store; recreate and re-backfill")
    if catalog:
        log = open_log(con, config)
        info = check(
            log.config,
            create_objects=create_objects,
            slot=log.registered_slot(),
            fault=fault,
            registry=log.registry(),
            identity_default=identity_default_from(log.execute),
        )
    else:
        binding, major = source_binding(config)
        unit_config = UnitConfig(chunk_bytes=config.chunk_bytes)
        configured = _configured(config, binding, unit_config, major)
        # The deploy ran before this store existed and recorded no levels: the ones it would
        # have (the source's Flights in cdc_ops) decide the first registration's identity
        # check, and are recorded below so the first ingest run agrees.
        flights, absent, identity_default = deployed(con, config, ops_database)
        # A non-provisioning probe must not poison an empty store when objects
        # are missing. Provisioning still requires the durable marker first, so it
        # rehearses every check (including whether this role can create the objects)
        # before the marker: a refusal leaves no incomplete bootstrap behind.
        if create_objects:
            rehearsed = check(
                configured,
                create_objects=True,
                fault=fault,
                rehearse=True,
                identity_default=identity_default,
            )
            if rehearsed:
                fault("after_standby_slot")
        else:
            info = check(configured, fault=fault, identity_default=identity_default)
        log = open_log(
            con,
            configured,
            create=True,
            binding=binding,
            unit_config=unit_config,
            server_major=major,
        )
        fault("after_initialize")
        if create_objects:
            # The rehearsal reported the stages up to the objects; report only theirs.
            def objects_only(stage):
                if stage in OBJECT_STAGES:
                    fault(stage)

            info = check(
                configured,
                create_objects=True,
                fault=objects_only,
                identity_default=identity_default,
            )
        if rehearsed:
            info.created.update(rehearsed)  # the rehearsal made the standby slot
        elif info.timeline is not None and not info.created.get("slot"):
            info.warnings.append(adopted_slot_warning(configured))
    if not catalog:
        from cdc_flight.core.ops.releases import declare_absent, record_deployed

        for command, flight_id in flights.items():
            record_deployed(log.execute, command, flight_id)
        for command in absent:
            declare_absent(log.execute, command, "preflight")
    fault("before_register")
    log.register(
        info.identity, info.initial_lsn, info.tables, created=info.created, timeline=info.timeline
    )
    fault("after_register")
    return log, info
