"""PostgreSQL's part of first-time setup (docs/setup.md): the server checklist (step 2) and the
DBA script (step 3), generated from the setup answers.

The DBA script runs in psql as an admin, in two phases:
1. Read-only: the server settings it needs, the existing CDC objects (a re-run verifies them),
   and a decision per table: keyed (it joins the publication), or left out with its reason (no
   key, row-level security the owner didn't opt in, not found). A server setting or an object
   that doesn't fit stops the script before any change, as does a table this admin can't manage.
2. After the person answers "yes": the role (its password typed at psql's prompt, never in the
   script), its grants, the heartbeat table, any read-all policy the owner opted in, and the
   publication. Every step is idempotent, so the script can run again.

The script holds no secret. Every name reaches SQL only as a string literal in the input table
(read by the DO blocks with format('%I')), or in psql's double-quoted meta-command form.
Pure: no I/O. For an RDS read replica the script runs on the primary: it checks the primary's settings,
then also schedules the pg_cron heartbeat job after phase 2's commit.
"""

from __future__ import annotations

from dataclasses import dataclass

PUBLICATION = "md_cdc_{source}_pub"
HEARTBEAT = ("public", "md_cdc_heartbeat")
POLICY = "md_cdc_read_all"
FREE_SLOTS, FREE_SENDERS = 2, 3


class SetupUnsupported(ValueError):
    """A setup this release can't generate; the message says what to do instead."""


REPLICA = "a read replica's setup is manual for now: follow docs/read-replica.md"
# A read replica on a provider setup doesn't cover (the user's approved wording, 2026-12-15).
REPLICA_AURORA = (
    "Aurora readers don't support logical decoding. Set up the source from the cluster (writer) "
    "endpoint, as a primary."
)
REPLICA_SUPABASE = (
    "Setup doesn't support a Supabase read replica: it isn't qualified. Set up the source on the "
    "primary, or follow docs/read-replica.md by hand."
)


def replica_refusal(answers):
    """Why setup can't set up this read replica, or None. Only an RDS read replica's own instance
    endpoint passes: preflight's endpoint refusal, word for word, for any other RDS endpoint."""
    if answers.provider == "aurora":
        return REPLICA_AURORA
    if answers.provider == "supabase":
        return REPLICA_SUPABASE
    if answers.provider != "rds":
        return REPLICA
    from cdc_flight.sources.postgres.standby import endpoint_refusal

    return endpoint_refusal(answers.host)


# How to size the WAL cap (drill3 batch, the user's approved wording, 2026-12-16).
WAL_CAP_SIZE = (
    " Size it for the longest pause you want capture to survive: the WAL written in that time at "
    "the busiest."
)
# What the Dive shows once ingest has run (the user's approved wording, 2026-12-17): the outage
# the cap covers, from the WAL generation rate.
WAL_CAP_DIVE = " After the first day of runs, the Dive shows the outage it covers."


# The checklist (step 2). Each item has an id: the DBA script's phase 1 and the setup check
# report the same ids.
@dataclass(frozen=True)
class Item:
    id: str
    text: str


def checklist(answers, addresses):
    """Step 2's items for this provider. `addresses` is the region's egress addresses, or None
    when the release doesn't list the region (the network item then points to MotherDuck's
    page)."""
    if answers.mode != "primary":
        refusal = replica_refusal(answers)
        if refusal:
            raise SetupUnsupported(refusal)
        return replica_checklist(answers, addresses)
    p = answers.provider
    items = []
    if p == "rds":
        items.append(
            Item(
                "wal_level",
                "In a custom parameter group attached to the instance (the default group can't be "
                "changed or copied: create one in the instance's family, such as postgres17), set "
                "rds.logical_replication = 1. It sets wal_level = logical.",
            )
        )
    elif p == "aurora":
        items.append(
            Item(
                "wal_level",
                "In a custom cluster parameter group associated with the cluster, "
                "set rds.logical_replication = 1. It sets wal_level = logical on the writer.",
            )
        )
    elif p == "self_managed":
        items.append(Item("wal_level", "Set wal_level = logical."))
    else:  # supabase: already logical; reachable only with the IPv4 add-on
        items.append(
            Item(
                "ipv4",
                "The project needs Supabase's IPv4 add-on: Flights connect over IPv4 "
                "only, and the connection poolers can't carry logical replication.",
            )
        )
    cap = (
        "Set max_slot_wal_keep_size to a size comfortably below the server's storage, so a stalled "
        "slot hits this cap before it fills the disk (it's unlimited by default)."
        + WAL_CAP_SIZE
        + WAL_CAP_DIVE
    )
    if p == "supabase":
        cap += " Supabase sets it with its CLI: supabase postgres-config update."
    items.append(Item("wal_cap", cap))
    items.append(Item("slots", f"max_replication_slots leaves room for {FREE_SLOTS} more slots."))
    items.append(
        Item("senders", f"max_wal_senders leaves room for about {FREE_SENDERS} more senders.")
    )
    restart = {
        "rds": "Reboot the instance: rds.logical_replication is static, so plan a maintenance window.",
        "aurora": "Reboot the writer, then each reader, so every failover target picks up the group.",
        "self_managed": "Restart PostgreSQL: wal_level takes effect only at a restart.",
    }.get(p)
    if restart:
        items.append(Item("restart", restart))
    items.append(Item("network", network_text(answers, addresses)))
    return items


# An RDS read replica's checklist (setup-replica design, section 4): one custom parameter group on
# both instances. The user's approved wording, 2026-12-15.
REPLICA_ITEMS = (
    (
        "version",
        "Both instances run PostgreSQL 16 or later: logical decoding on a read replica needs it.",
    ),
    (
        "wal_level",
        "Make one custom parameter group in the instances' family, such as postgres17 (the default "
        "group can't be changed or copied), and attach it to both the primary and the read replica. "
        "In it, set rds.logical_replication = 1. It sets wal_level = logical on both.",
    ),
    (
        "pg_cron",
        "In the same group, add pg_cron to shared_preload_libraries, keeping the libraries it already "
        "lists, and set cron.database_name = {database}. The heartbeat job runs with pg_cron on the "
        "primary.",
    ),
    (
        "feedback",
        "In the same group, set hot_standby_feedback = 1. Without it the primary can remove catalog "
        "rows the read replica's slot needs, and the slot is lost.",
    ),
    (
        "wal_cap",
        "In the same group, set max_slot_wal_keep_size to a size comfortably below each instance's "
        "storage, so a stalled slot hits this cap before it fills the disk (it's unlimited by "
        "default). On the primary it also caps the slot RDS keeps for the read replica."
        + WAL_CAP_SIZE
        + WAL_CAP_DIVE,
    ),
    (
        "slots",
        f"On the read replica, max_replication_slots leaves room for {FREE_SLOTS} more slots.",
    ),
    (
        "senders",
        f"On the read replica, max_wal_senders leaves room for about {FREE_SENDERS} more senders.",
    ),
    (
        "restart",
        "Reboot the primary, then the read replica: rds.logical_replication and "
        "shared_preload_libraries are static, so plan a maintenance window. After the read "
        "replica's reboot, wait until RDS shows that its replication resumed (about 3 minutes).",
    ),
)


def replica_checklist(answers, addresses):
    """Step 2's items for an RDS read replica: both instances' settings, then the network rule for
    the read replica, the only host a Flight connects to."""
    items = [Item(i, text.format(database=answers.database)) for i, text in REPLICA_ITEMS]
    items.append(Item("network", network_text(answers, addresses)))
    return items


def network_text(answers, addresses):
    # In replica mode the Flights connect only to the read replica (approved wording, 2026-12-15).
    to = " to the read replica" if answers.mode == "replica" else ""
    if addresses:
        return (
            f"Allow connections{to} on port {answers.port} from MotherDuck's Flight addresses for "
            f"the region {answers.region}: {', '.join(addresses)}."
        )
    # R5-T1 (approved owner text, 2026-12-10), its first two sentences: the agent adds the third.
    from cdc_flight.core.setup import egress

    if answers.region is None:
        # No region in the answers, and draft couldn't read the org's (approved, 2026-12-16).
        return (
            "Setup couldn't read the org's MotherDuck region. Find it with SELECT region FROM "
            "md_user_info(), and its Flight addresses on MotherDuck's page \"Connecting to external "
            f'systems" ({egress.SOURCE}), and allow connections{to} on port {answers.port} from '
            "those addresses."
        )
    return (
        f"This release doesn't list MotherDuck's Flight addresses for the region {answers.region}. "
        f'Find them on MotherDuck\'s page "Connecting to external systems" ({egress.SOURCE}), '
        f"and allow connections{to} on port {answers.port} from those addresses."
    )


# The DBA script, as typed pieces: render() makes psql text; tests run the SQL pieces directly.
@dataclass(frozen=True)
class Piece:
    kind: str  # sql | meta | gate | prompt | password
    text: str = ""
    var: str = ""
    message: str = ""


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def psql_quoted(value):
    """A psql meta-command argument in double quotes (a doubled quote is a literal one)."""
    return '"' + value.replace('"', '""') + '"'


def publication_name(answers):
    return PUBLICATION.format(source=answers.source_id)


def _inputs(answers):
    rows = [
        ("role", answers.role, None),
        ("provider", answers.provider, None),
        ("publication", publication_name(answers), None),
        ("heartbeat", *HEARTBEAT),
        ("slot", f"md_cdc_{answers.source_id}", None),
    ]
    if answers.mode == "replica":
        from cdc_flight.sources.postgres import heartbeat_job

        rows.append(("job", heartbeat_job.job_name(answers.source_id), None))
    rows += [("table", s, t) for s, t in answers.tables]
    rows += [("rls", s, t) for s, t in answers.rls_opt_in]
    values = ",\n  ".join(
        f"({literal(k)}, {literal(a)}, {'NULL' if b is None else literal(b)})" for k, a, b in rows
    )
    return (
        "CREATE TEMP TABLE md_cdc_setup_input (kind text NOT NULL, a text NOT NULL, b text);\n"
        f"INSERT INTO md_cdc_setup_input (kind, a, b) VALUES\n  {values};"
    )


_SERVER = f"""CREATE TEMP TABLE md_cdc_setup_server AS
WITH s AS (
  SELECT current_setting('server_version_num')::int AS version,
         current_setting('wal_level') AS wal_level,
         current_setting('server_encoding') AS encoding,
         pg_is_in_recovery() AS in_recovery,
         current_setting('max_slot_wal_keep_size') AS wal_cap,
         current_setting('max_replication_slots')::int
           - (SELECT count(*) FROM pg_replication_slots
               WHERE slot_name <> (SELECT a FROM md_cdc_setup_input WHERE kind = 'slot')) AS free_slots,
         current_setting('max_wal_senders')::int
           - (SELECT count(*) FROM pg_stat_replication) AS free_senders
)
SELECT * FROM (VALUES
  ('version', (SELECT version FROM s)::text, 'PostgreSQL 13 or later', (SELECT version >= 130000 FROM s), true),
  ('wal_level', (SELECT wal_level FROM s), 'logical', (SELECT wal_level = 'logical' FROM s), true),
  ('encoding', (SELECT encoding FROM s), 'UTF8', (SELECT encoding = 'UTF8' FROM s), true),
  ('primary', (SELECT CASE WHEN in_recovery THEN 'a replica' ELSE 'the primary' END FROM s),
   'the primary', (SELECT NOT in_recovery FROM s), true),
  ('slots', (SELECT free_slots FROM s)::text || ' free', '{FREE_SLOTS} free',
   (SELECT free_slots >= {FREE_SLOTS} FROM s), true),
  ('senders', (SELECT free_senders FROM s)::text || ' free', '{FREE_SENDERS} free',
   (SELECT free_senders >= {FREE_SENDERS} FROM s), true),
  ('wal_cap', (SELECT wal_cap FROM s), 'a cap below the storage (a warning only)',
   (SELECT wal_cap <> '-1' FROM s), false)
) AS v(item, value, needs, ok, blocking);
SELECT item, value, needs, CASE WHEN ok THEN 'ok' WHEN blocking THEN 'NOT READY' ELSE 'warning' END AS status
  FROM md_cdc_setup_server;"""

# A read replica's script runs on the primary: the primary's settings only (the read replica's are
# the checklist's, and check reads them there). PostgreSQL 16 or later, and pg_cron preloaded for
# this database. cron.database_name may be readable only by a superuser, so a failed read is
# "unknown": a warning, and phase 2's CREATE EXTENSION then fails with pg_cron's own message if it
# isn't preloaded (the script can run again).
_SERVER_REPLICA = """CREATE TEMP TABLE md_cdc_setup_cron (setting text, readable boolean);
DO $md_cdc$
BEGIN
  INSERT INTO md_cdc_setup_cron (setting, readable) VALUES (current_setting('cron.database_name', true), true);
EXCEPTION WHEN OTHERS THEN
  INSERT INTO md_cdc_setup_cron (setting, readable) VALUES (NULL, false);
END
$md_cdc$;
CREATE TEMP TABLE md_cdc_setup_server AS
WITH s AS (
  SELECT current_setting('server_version_num')::int AS version,
         current_setting('wal_level') AS wal_level,
         current_setting('server_encoding') AS encoding,
         pg_is_in_recovery() AS in_recovery
), c AS (SELECT setting, readable FROM md_cdc_setup_cron)
SELECT * FROM (VALUES
  ('version', (SELECT version FROM s)::text, 'PostgreSQL 16 or later', (SELECT version >= 160000 FROM s), true),
  ('wal_level', (SELECT wal_level FROM s), 'logical', (SELECT wal_level = 'logical' FROM s), true),
  ('encoding', (SELECT encoding FROM s), 'UTF8', (SELECT encoding = 'UTF8' FROM s), true),
  ('primary', (SELECT CASE WHEN in_recovery THEN 'a replica' ELSE 'the primary' END FROM s),
   'the primary', (SELECT NOT in_recovery FROM s), true),
  ('pg_cron', (SELECT CASE WHEN NOT readable THEN 'unknown' ELSE coalesce(setting, 'not preloaded') END FROM c),
   'cron.database_name = ' || current_database(),
   -- coalesce: a NULL ok would pass the gate (bool_and skips NULLs).
   (SELECT readable AND coalesce(setting = current_database(), false) FROM c), (SELECT readable FROM c))
) AS v(item, value, needs, ok, blocking);
SELECT item, value, needs, CASE WHEN ok THEN 'ok' WHEN blocking THEN 'NOT READY' ELSE 'warning' END AS status
  FROM md_cdc_setup_server;"""

# A read replica's heartbeat job, checked before any change: the job runs as the admin who
# schedules it, so that admin must be able to write the heartbeat table (one another source or a
# manual setup made keeps its owner), and pg_cron knows a job by (name, user), so a job of this
# name another admin scheduled would be a second job. cron.job may not exist yet.
_EXISTING_REPLICA = """DO $md_cdc$
DECLARE
  r record;
  v_job text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'job');
  v_hb text := (SELECT format('%I.%I', a, b) FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_owner text;
BEGIN
  IF to_regclass(v_hb) IS NOT NULL THEN
    SELECT pg_get_userbyid(relowner) INTO v_owner FROM pg_class WHERE oid = v_hb::regclass;
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('heartbeat_write',
      has_table_privilege(current_user, v_hb, 'SELECT') AND has_table_privilege(current_user, v_hb, 'INSERT')
        AND has_table_privilege(current_user, v_hb, 'UPDATE'),
      format('This admin can''t write the heartbeat table %s, which %s owns, so the heartbeat job would '
             'fail. As %s, run: GRANT SELECT, INSERT, UPDATE ON %s TO %I; then run this script again.',
             v_hb, v_owner, v_owner, v_hb, current_user));
  END IF;
  IF to_regclass('cron.job') IS NOT NULL THEN
    FOR r IN SELECT username FROM cron.job WHERE jobname = v_job LOOP
      INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('cron_job', r.username = current_user,
        format('The heartbeat job %s already exists, scheduled by %s. Run this script as %s, or '
               'unschedule that job first.', v_job, r.username, r.username));
    END LOOP;
  END IF;
END
$md_cdc$;"""

_EXISTING = """CREATE TEMP TABLE md_cdc_setup_existing (item text, ok boolean, detail text);
DO $md_cdc$
DECLARE
  r record;
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_pub text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication');
  v_hb_schema text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_hb_table text := (SELECT b FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_cols text;
  v_ok boolean;
  v_fits boolean;
BEGIN
  SELECT * INTO r FROM pg_roles WHERE rolname = v_role;
  IF FOUND THEN
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('role',
      NOT (r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolbypassrls) AND r.rolcanlogin
        AND NOT EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
                        WHERE m.member = r.oid
                          AND g.rolname NOT IN ('rds_replication', 'pg_read_all_stats'))
        -- It owns nothing, in any database: the CDC role is only ever granted to.
        AND NOT EXISTS (SELECT 1 FROM pg_shdepend d WHERE d.refclassid = 'pg_authid'::regclass
                        AND d.refobjid = r.oid AND d.deptype = 'o'),
      'it exists: it must be a login role with no SUPERUSER, CREATEROLE, CREATEDB or BYPASSRLS, '
      'no role membership but rds_replication or pg_read_all_stats, and no objects of its own');
  ELSE
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('role_create',
      coalesce((SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname = current_user), false),
      'the role does not exist, and this admin cannot create roles (CREATEROLE)');
  END IF;
  -- Giving the role replication: RDS and Aurora grant rds_replication (this admin needs it WITH
  -- ADMIN OPTION); elsewhere the REPLICATION attribute (a superuser, or on 16+ an admin with
  -- CREATEROLE and REPLICATION itself).
  -- Not needed when the role already has replication (a re-run). Supabase isn't gated here: its
  -- postgres role creates replication roles through supautils, which vanilla rules don't predict,
  -- so phase 2's own error stops it if it can't.
  INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('replication_grant',
    coalesce(EXISTS (SELECT 1 FROM pg_roles c WHERE c.rolname = v_role
                       AND (c.rolreplication
                            OR EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
                                       WHERE m.member = c.oid AND g.rolname = 'rds_replication')))
             OR (SELECT a FROM md_cdc_setup_input WHERE kind = 'provider') = 'supabase', false)
    OR coalesce(CASE WHEN (SELECT a FROM md_cdc_setup_input WHERE kind = 'provider') IN ('rds', 'aurora') THEN
           EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rds_replication')
           AND ((SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
                OR pg_has_role(current_user, (SELECT oid FROM pg_roles WHERE rolname = 'rds_replication'),
                               'MEMBER WITH ADMIN OPTION'))
         ELSE (SELECT rolsuper OR (current_setting('server_version_num')::int >= 160000
                                   AND rolcreaterole AND rolreplication)
                 FROM pg_roles WHERE rolname = current_user)
    END, false),
    'this admin cannot give the CDC role replication: on RDS and Aurora it needs rds_replication WITH '
    'ADMIN OPTION; elsewhere a superuser, or on PostgreSQL 16+ CREATEROLE and REPLICATION');
  SELECT * INTO r FROM pg_publication WHERE pubname = v_pub;
  IF FOUND THEN
    -- Preflight's conditions (sources/postgres/preflight.py): no FOR ALL TABLES, every action,
    -- through partition roots, no generated columns (18+), and on 15+ no TABLES IN SCHEMA and no
    -- row filters or column lists.
    v_ok := NOT r.puballtables AND r.pubviaroot AND r.pubinsert AND r.pubupdate AND r.pubdelete
            AND r.pubtruncate AND coalesce(to_jsonb(r) ->> 'pubgencols', 'n') = 'n';
    IF current_setting('server_version_num')::int >= 150000 THEN
      EXECUTE 'SELECT NOT EXISTS (SELECT 1 FROM pg_publication_namespace WHERE pnpubid = $1) '
              'AND NOT EXISTS (SELECT 1 FROM pg_publication_rel WHERE prpubid = $1 '
              'AND (prqual IS NOT NULL OR prattrs IS NOT NULL))' INTO v_fits USING r.oid;
      v_ok := v_ok AND v_fits;
    END IF;
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('publication', v_ok,
      'it exists: it must list its tables (not FOR ALL TABLES or TABLES IN SCHEMA), publish insert, '
      'update, delete and truncate through partition roots, with no row filter, column list or '
      'generated columns');
  ELSE
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('publication_create',
      has_database_privilege(current_database(), 'CREATE'),
      'the publication does not exist, and this admin cannot create one (CREATE on the database)');
  END IF;
  IF to_regclass(format('%I.%I', v_hb_schema, v_hb_table)) IS NOT NULL THEN
    SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod) || CASE WHEN attnotnull THEN ' not null' ELSE '' END,
                      ', ' ORDER BY attnum) INTO v_cols
      FROM pg_attribute
     WHERE attrelid = format('%I.%I', v_hb_schema, v_hb_table)::regclass AND attnum > 0 AND NOT attisdropped;
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('heartbeat',
      v_cols = 'id text not null, marker text not null'
        AND EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = format('%I.%I', v_hb_schema, v_hb_table)::regclass
                    AND i.indisprimary AND i.indnatts = 1
                    AND (SELECT attname FROM pg_attribute WHERE attrelid = i.indrelid AND attnum = i.indkey[0]) = 'id'),
      'it exists: it must be exactly (id text PRIMARY KEY, marker text NOT NULL)');
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('heartbeat_grant',
      pg_has_role(current_user, (SELECT relowner FROM pg_class
                                 WHERE oid = format('%I.%I', v_hb_schema, v_hb_table)::regclass), 'USAGE')
        AND has_schema_privilege(v_hb_schema, 'USAGE WITH GRANT OPTION'),
      'it exists: this admin must manage it (be its owner or a member of the owner) and grant USAGE '
      'on its schema');
  ELSE
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('heartbeat_create',
      has_schema_privilege(v_hb_schema, 'CREATE') AND has_schema_privilege(v_hb_schema, 'USAGE WITH GRANT OPTION'),
      'the heartbeat table does not exist, and this admin cannot create it in its schema '
      '(CREATE, and USAGE with the grant option)');
  END IF;
END
$md_cdc$;"""

_TABLES = """CREATE TEMP TABLE md_cdc_setup_tables AS
WITH role AS (SELECT a AS name FROM md_cdc_setup_input WHERE kind = 'role'),
hb AS (SELECT a AS s, b AS t FROM md_cdc_setup_input WHERE kind = 'heartbeat'),
asked AS (SELECT a AS s, b AS t FROM md_cdc_setup_input WHERE kind = 'table'),
found AS (
  SELECT DISTINCT n.nspname AS s, c.relname AS t, c.oid, c.relowner, c.relreplident, c.relrowsecurity,
         c.relforcerowsecurity
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN asked q ON q.s = n.nspname AND (q.t = '*' OR q.t = c.relname)
   WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
     AND (n.nspname, c.relname) NOT IN (SELECT s, t FROM hb)
),
missing AS (
  SELECT q.s, q.t FROM asked q
   WHERE NOT EXISTS (SELECT 1 FROM found f WHERE f.s = q.s AND (q.t = '*' OR f.t = q.t))
),
cdc AS (SELECT r.oid FROM pg_roles r, role WHERE r.rolname = role.name),
judged AS (
  SELECT f.s, f.t, pg_get_userbyid(f.relowner) AS owner,
         EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = f.oid AND i.indisprimary) AS has_pk,
         f.relreplident,
         f.relrowsecurity AND (f.relforcerowsecurity OR NOT coalesce(
           (SELECT r.rolbypassrls OR r.oid = f.relowner FROM pg_roles r, role WHERE r.rolname = role.name), false))
           AS rls_applies,
         EXISTS (SELECT 1 FROM md_cdc_setup_input i WHERE i.kind = 'rls' AND i.a = f.s AND i.b = f.t) AS rls_opted_in,
         -- A restrictive SELECT or ALL policy that applies to the CDC role: PUBLIC, the role, a role it's
         -- a member of, or (RDS, Aurora) rds_replication, which phase 2 grants it (row_security.py).
         EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = f.oid AND NOT p.polpermissive
                   AND p.polcmd IN ('r', '*')
                   AND (0 = ANY (p.polroles)
                        OR (SELECT oid FROM cdc) = ANY (p.polroles)
                        OR EXISTS (SELECT 1 FROM unnest(p.polroles) x, cdc
                                   WHERE x <> 0 AND pg_has_role(cdc.oid, x, 'MEMBER'))
                        OR ((SELECT a FROM md_cdc_setup_input WHERE kind = 'provider') IN ('rds', 'aurora')
                            AND (SELECT oid FROM pg_roles WHERE rolname = 'rds_replication') = ANY (p.polroles))))
           AS restricted,
         -- A policy already named md_cdc_read_all that isn't the read-all policy for this role.
         EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = f.oid AND p.polname = 'md_cdc_read_all'
                   AND NOT (p.polpermissive AND p.polcmd IN ('r', '*')
                            AND pg_get_expr(p.polqual, p.polrelid) = 'true'
                            AND p.polroles = ARRAY[(SELECT oid FROM cdc)]::oid[]))
           AS bad_policy,
         pg_has_role(current_user, f.relowner, 'USAGE') AS can_manage,
         has_schema_privilege(f.s, 'USAGE WITH GRANT OPTION') AS can_grant_schema
    FROM found f
)
SELECT s AS schema_name, t AS table_name, owner,
       CASE
         WHEN relreplident = 'n' THEN 'left out'
         WHEN NOT has_pk AND relreplident <> 'i' THEN 'left out'
         WHEN rls_applies AND restricted THEN 'left out'
         WHEN rls_applies AND NOT rls_opted_in THEN 'left out'
         WHEN rls_applies AND bad_policy THEN 'left out'
         WHEN NOT can_manage OR NOT can_grant_schema THEN 'needs its owner'
         WHEN rls_applies THEN 'keyed, read-all policy'
         ELSE 'keyed'
       END AS decision,
       CASE
         WHEN relreplident = 'n' THEN 'its replica identity is NOTHING'
         WHEN NOT has_pk AND relreplident <> 'i' THEN 'no primary key or replica identity index (it can join later as insert-only)'
         WHEN rls_applies AND restricted THEN 'a restrictive row-level security policy applies to the CDC role'
         WHEN rls_applies AND NOT rls_opted_in THEN 'row-level security hides rows from the CDC role, and the owner didn''t opt it in'
         WHEN rls_applies AND bad_policy THEN 'a policy named md_cdc_read_all exists and is not the read-all policy for the CDC role'
         WHEN NOT can_grant_schema AND can_manage THEN 'this admin cannot grant USAGE on the schema ' || quote_ident(s) || ': run as its owner, or get USAGE on it WITH GRANT OPTION'
         WHEN NOT can_manage THEN 'run this script as its owner ' || quote_ident(owner) || ', or GRANT ' || quote_ident(owner) || ' TO ' || quote_ident(current_user)
         WHEN rls_applies THEN 'the owner opted in: the CDC role reads every row, past row-level security'
         ELSE ''
       END AS reason
  FROM judged
UNION ALL
SELECT s, t, NULL, 'left out',
       CASE WHEN t = '*' THEN 'no tables in this schema, or no such schema'
            ELSE 'not found (a table, or a partitioned table''s root)' END
  FROM missing;
SELECT schema_name, table_name, decision, reason FROM md_cdc_setup_tables ORDER BY 1, 2;"""

_NEW_ROLE = """SELECT NOT EXISTS (SELECT 1 FROM pg_roles
                   WHERE rolname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'role')) AS md_cdc_new_role"""

_READY = """SELECT coalesce((SELECT bool_and(ok) FROM md_cdc_setup_server WHERE blocking), false)
   AND NOT EXISTS (SELECT 1 FROM md_cdc_setup_existing WHERE ok IS NOT TRUE)
   AND NOT EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision = 'needs its owner')
   AND EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%') AS md_cdc_ready"""

_NOT_READY = (
    "Stopped before any change. If a server setting says NOT READY, the server is not ready: do the "
    "server checklist first, then run the script again. An existing object or a table owner that "
    "does not fit is named above. With no keyed table there is nothing to capture."
)
# T5 (the user's approved wording, 2026-12-15): a read replica's script stops the same way, and
# says where it runs.
_NOT_READY_REPLICA = (
    _NOT_READY
    + " In replica mode, run this script on the primary: the read replica can't be written."
)

_ROLE = """DO $md_cdc$
DECLARE v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN
    IF (SELECT a FROM md_cdc_setup_input WHERE kind = 'provider') IN ('rds', 'aurora') THEN
      EXECUTE format('CREATE ROLE %I LOGIN', v_role);
    ELSE
      -- One statement, as Supabase's own guide does (and what PostgreSQL 16+ lets a CREATEROLE
      -- admin with REPLICATION do).
      EXECUTE format('CREATE ROLE %I LOGIN REPLICATION', v_role);
    END IF;
  END IF;
END
$md_cdc$;"""

_GRANTS = """DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_provider text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'provider');
  r record;
BEGIN
  -- Only when the role lacks replication: a re-run then needs no replication privilege.
  IF v_provider IN ('rds', 'aurora') THEN
    IF NOT EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
                   JOIN pg_roles c ON c.oid = m.member
                   WHERE c.rolname = v_role AND g.rolname = 'rds_replication') THEN
      EXECUTE format('GRANT rds_replication TO %I', v_role);
    END IF;
  ELSIF NOT (SELECT rolreplication FROM pg_roles WHERE rolname = v_role) THEN
    EXECUTE format('ALTER ROLE %I REPLICATION', v_role);
  END IF;
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), v_role);
  FOR r IN SELECT DISTINCT schema_name FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%' LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', r.schema_name, v_role);
  END LOOP;
  FOR r IN SELECT schema_name, table_name FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%' LOOP
    EXECUTE format('GRANT SELECT ON %I.%I TO %I', r.schema_name, r.table_name, v_role);
  END LOOP;
END
$md_cdc$;"""

# A read replica's CDC role only reads the heartbeat: the primary's pg_cron job writes it. The
# optional pg_read_all_stats (the read replica's upstream status in the diagnostics) only when this
# admin can grant it.
_HEARTBEAT_REPLICA = """DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_s text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_t text := (SELECT b FROM md_cdc_setup_input WHERE kind = 'heartbeat');
BEGIN
  EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (id text PRIMARY KEY, marker text NOT NULL)', v_s, v_t);
  EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', v_s, v_role);
  EXECUTE format('GRANT SELECT ON %I.%I TO %I', v_s, v_t, v_role);
  IF (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
     OR pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER WITH ADMIN OPTION') THEN
    EXECUTE format('GRANT pg_read_all_stats TO %I', v_role);
  END IF;
END
$md_cdc$;"""

_HEARTBEAT = """DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_s text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_t text := (SELECT b FROM md_cdc_setup_input WHERE kind = 'heartbeat');
BEGIN
  EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (id text PRIMARY KEY, marker text NOT NULL)', v_s, v_t);
  EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', v_s, v_role);
  EXECUTE format('GRANT SELECT, INSERT, UPDATE ON %I.%I TO %I', v_s, v_t, v_role);
END
$md_cdc$;"""

_POLICIES = f"""DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  r record;
BEGIN
  FOR r IN SELECT schema_name, table_name FROM md_cdc_setup_tables WHERE decision = 'keyed, read-all policy' LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = r.schema_name AND tablename = r.table_name
                   AND policyname = '{POLICY}') THEN
      EXECUTE format('CREATE POLICY {POLICY} ON %I.%I FOR SELECT TO %I USING (true)',
                     r.schema_name, r.table_name, v_role);
    END IF;
  END LOOP;
END
$md_cdc$;"""

_PUBLICATION = """DO $md_cdc$
DECLARE
  v_pub text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication');
  v_hb text := (SELECT format('%I.%I', a, b) FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_list text;
  r record;
BEGIN
  SELECT string_agg(format('%I.%I', schema_name, table_name), ', ' ORDER BY schema_name, table_name)
    INTO v_list FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%';
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = v_pub) THEN
    EXECUTE format('CREATE PUBLICATION %I FOR TABLE %s, %s WITH (publish_via_partition_root = true)',
                   v_pub, v_list, v_hb);
  ELSE
    FOR r IN SELECT format('%I.%I', schema_name, table_name) AS name FROM md_cdc_setup_tables t
              WHERE decision LIKE 'keyed%' AND NOT EXISTS (
                SELECT 1 FROM pg_publication_tables p WHERE p.pubname = v_pub
                   AND p.schemaname = t.schema_name AND p.tablename = t.table_name)
             UNION ALL
             SELECT v_hb WHERE NOT EXISTS (
                SELECT 1 FROM pg_publication_tables p, md_cdc_setup_input i WHERE p.pubname = v_pub
                   AND i.kind = 'heartbeat' AND p.schemaname = i.a AND p.tablename = i.b) LOOP
      EXECUTE format('ALTER PUBLICATION %I ADD TABLE %s', v_pub, r.name);
    END LOOP;
  END IF;
END
$md_cdc$;"""

# pg_publication_tables is filtered by a scalar subquery, not a join: the planner pushes it down to
# this one publication, so a concurrent DROP PUBLICATION elsewhere can't make
# pg_get_publication_tables raise for a publication that's gone.
_EXTRA_TABLES = """SELECT count(*) = 0 AS md_cdc_pub_fits
  FROM pg_publication_tables p
 WHERE p.pubname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication')
   AND (p.schemaname, p.tablename) NOT IN (SELECT schema_name, table_name FROM md_cdc_setup_tables
                                           WHERE decision LIKE 'keyed%')
   AND (p.schemaname, p.tablename) NOT IN (SELECT a, b FROM md_cdc_setup_input WHERE kind = 'heartbeat')"""

_SUMMARY = """SELECT p.schemaname AS schema_name, p.tablename AS table_name, 'published' AS state
  FROM pg_publication_tables p
 WHERE p.pubname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication') ORDER BY 1, 2;"""


def _cron_job(answers):
    """A read replica's heartbeat job, after phase 2's commit: a pg_cron failure (not preloaded,
    another database) then leaves the role, grants and publication in place, and the script can run
    again once it's fixed. cron.schedule updates this admin's job of the same name."""
    from cdc_flight.sources.postgres import heartbeat_job

    job = heartbeat_job.job_name(answers.source_id)
    return (
        "-- The heartbeat job on the primary: it writes the heartbeat table every minute.\n"
        "CREATE EXTENSION IF NOT EXISTS pg_cron;\n"
        + heartbeat_job.schedule_sql(".".join(HEARTBEAT), answers.source_id)
        + f"\nSELECT jobname, schedule, active FROM cron.job WHERE jobname = {literal(job)}"
        " AND username = current_user;"
    )


def dba_script_pieces(answers):
    if answers.mode != "primary" and replica_refusal(answers):
        raise SetupUnsupported(replica_refusal(answers))
    replica = answers.mode == "replica"
    existing = _EXISTING + ("\n" + _EXISTING_REPLICA if replica else "")
    pieces = [
        Piece("meta", "\\set ON_ERROR_STOP on"),
        Piece("meta", f"\\connect {psql_quoted(answers.database)}"),
        Piece("sql", "SET standard_conforming_strings = on;\nSELECT current_database();"),
        Piece("sql", "-- Phase 1, read-only: what this script will do.\n" + _inputs(answers)),
        Piece(
            "sql",
            "-- The server settings the CDC role needs.\n"
            + (_SERVER_REPLICA if replica else _SERVER),
        ),
        Piece(
            "sql",
            "-- CDC objects that already exist (a re-run checks them).\n"
            + existing
            + "\nSELECT item, CASE WHEN ok THEN 'ok' ELSE 'DOESN''T FIT' END AS status,"
            + " CASE WHEN ok THEN NULL ELSE detail END AS detail"
            + " FROM md_cdc_setup_existing;",
        ),
        Piece("sql", "-- A decision per table.\n" + _TABLES),
        Piece("flag", _NEW_ROLE, "md_cdc_new_role"),
        Piece("gate", _READY, "md_cdc_ready", _NOT_READY_REPLICA if replica else _NOT_READY),
        Piece(
            "gate",
            _EXTRA_TABLES,
            "md_cdc_pub_fits",
            "Stopped before any change: the publication already holds tables beyond the keyed tables "
            "and the heartbeat. Remove them, or choose those tables too, then run the script again.",
        ),
        Piece("prompt", "Apply these decisions? (yes/no) ", "md_cdc_answer"),
        Piece(
            "sql",
            "-- Phase 2: the changes, in one transaction.\nBEGIN;\nSET LOCAL password_encryption = 'scram-sha-256';",
        ),
        Piece("sql", _ROLE),
        Piece("password", answers.role, "md_cdc_new_role"),
        Piece("sql", _GRANTS),
        Piece("sql", _HEARTBEAT_REPLICA if replica else _HEARTBEAT),
        Piece("sql", _POLICIES),
        Piece("sql", _PUBLICATION),
        Piece("sql", "COMMIT;\n" + _SUMMARY),
    ]
    if replica:
        pieces.append(Piece("sql", _cron_job(answers)))
    return pieces


def render(pieces):
    out = []
    for p in pieces:
        if p.kind in ("meta", "sql"):
            out.append(p.text)
        elif p.kind == "gate":
            # psql's single-quoted argument takes a doubled quote as one (literal() doubles it).
            out.append(
                f"{p.text} \\gset\n\\if :{p.var}\n\\else\n  \\echo {literal(p.message)}\n  \\quit\n\\endif"
            )
        elif p.kind == "prompt":
            out.append(
                f"\\prompt {literal(p.text)} {p.var}\n"
                f"SELECT lower(btrim(:'{p.var}')) = 'yes' AS md_cdc_apply \\gset\n"
                "\\if :md_cdc_apply\n\\else\n  \\echo 'Nothing was changed.'\n  \\quit\n\\endif"
            )
        elif p.kind == "flag":
            out.append(f"{p.text} \\gset")
        elif p.kind == "password":
            # Only for a role this run created: a re-run never resets a live source's password.
            out.append(
                f"\\if :{p.var}\n"
                f"  -- Type the CDC role's password at this prompt (psql doesn't show it).\n"
                f"  \\password {psql_quoted(p.text)}\n"
                "\\else\n"
                "  \\echo 'The CDC role already exists: its password is unchanged.'\n"
                "\\endif"
            )
        else:
            raise ValueError(p.kind)
    head = (
        "-- The CDC setup script for one PostgreSQL source (docs/setup.md, step 3). Run it as an admin\n"
        "-- with psql. It holds no password: psql asks for the CDC role's when it gets there.\n"
        "-- Phase 1 changes nothing and asks before phase 2. It's safe to run again.\n"
    )
    return head + "\n\n".join(out) + "\n"


def dba_script(answers):
    return render(dba_script_pieces(answers))
