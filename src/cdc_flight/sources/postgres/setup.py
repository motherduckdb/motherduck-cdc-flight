"""PostgreSQL's part of first-time setup (docs/setup.md): the server checklist (stop A) and the
DBA script (stop B), generated from the setup answers.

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
Pure: no I/O. Read replicas keep the manual script (docs/read-replica.md) for now.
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


# The checklist (stop A). Each item has an id: the DBA script's phase 1 and the setup check
# report the same ids.
@dataclass(frozen=True)
class Item:
    id: str
    text: str


def checklist(answers, addresses):
    """Stop A's items for this provider. `addresses` is the region's egress addresses, or None
    when the release doesn't list the region (the network item then points to MotherDuck's
    page)."""
    if answers.mode != "primary":
        raise SetupUnsupported(REPLICA)
    p = answers.provider
    items = []
    if p == "rds":
        items.append(
            Item(
                "wal_level",
                "In the instance's custom parameter group (the default group "
                "can't be changed), set rds.logical_replication = 1. It sets wal_level = logical.",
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


def network_text(answers, addresses):
    if addresses:
        return (
            f"Allow connections on port {answers.port} from MotherDuck's Flight addresses for the "
            f"region {answers.region}: {', '.join(addresses)}."
        )
    # R5-T1 (approved owner text, 2026-12-10), its first two sentences: the agent adds the third.
    from cdc_flight.core.setup import egress

    return (
        f"This release doesn't list MotherDuck's Flight addresses for the region {answers.region}. "
        f'Find them on MotherDuck\'s page "Connecting to external systems" ({egress.SOURCE}), '
        f"and allow connections on port {answers.port} from those addresses."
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
    ]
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
           - (SELECT count(*) FROM pg_replication_slots) AS free_slots,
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

_EXISTING = """CREATE TEMP TABLE md_cdc_setup_existing (item text, ok boolean, detail text);
DO $md_cdc$
DECLARE
  r record;
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_pub text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication');
  v_hb_schema text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_hb_table text := (SELECT b FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_cols text;
BEGIN
  SELECT * INTO r FROM pg_roles WHERE rolname = v_role;
  IF FOUND THEN
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('role',
      NOT (r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolbypassrls) AND r.rolcanlogin
        AND NOT EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
                        WHERE m.member = r.oid AND g.rolname <> 'rds_replication'),
      'it exists: it must be a login role with no SUPERUSER, CREATEROLE, CREATEDB or BYPASSRLS, '
      'and no role membership but rds_replication');
  END IF;
  SELECT * INTO r FROM pg_publication WHERE pubname = v_pub;
  IF FOUND THEN
    INSERT INTO md_cdc_setup_existing (item, ok, detail) VALUES ('publication',
      NOT r.puballtables AND r.pubviaroot AND r.pubinsert AND r.pubupdate AND r.pubdelete AND r.pubtruncate,
      'it exists: it must not be FOR ALL TABLES, and must publish insert, update, delete and truncate '
      'through partition roots');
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
  END IF;
END
$md_cdc$;"""

_TABLES = """CREATE TEMP TABLE md_cdc_setup_tables AS
WITH role AS (SELECT a AS name FROM md_cdc_setup_input WHERE kind = 'role'),
hb AS (SELECT a AS s, b AS t FROM md_cdc_setup_input WHERE kind = 'heartbeat'),
asked AS (SELECT a AS s, b AS t FROM md_cdc_setup_input WHERE kind = 'table'),
found AS (
  SELECT n.nspname AS s, c.relname AS t, c.oid, c.relowner, c.relreplident, c.relrowsecurity,
         c.relforcerowsecurity
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN asked q ON q.s = n.nspname AND (q.t = '*' OR q.t = c.relname)
   WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
     AND (n.nspname, c.relname) NOT IN (SELECT s, t FROM hb)
),
missing AS (
  SELECT q.s, q.t FROM asked q
   WHERE q.t <> '*' AND NOT EXISTS (SELECT 1 FROM found f WHERE f.s = q.s AND f.t = q.t)
),
judged AS (
  SELECT f.s, f.t, pg_get_userbyid(f.relowner) AS owner,
         EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = f.oid AND i.indisprimary) AS has_pk,
         f.relreplident,
         f.relrowsecurity AND (f.relforcerowsecurity OR NOT coalesce(
           (SELECT r.rolbypassrls OR r.oid = f.relowner FROM pg_roles r, role WHERE r.rolname = role.name), false))
           AS rls_applies,
         EXISTS (SELECT 1 FROM md_cdc_setup_input i WHERE i.kind = 'rls' AND i.a = f.s AND i.b = f.t) AS rls_opted_in,
         pg_has_role(current_user, f.relowner, 'USAGE') AS can_manage
    FROM found f
)
SELECT s AS schema_name, t AS table_name, owner,
       CASE
         WHEN relreplident = 'n' THEN 'left out'
         WHEN NOT has_pk AND relreplident <> 'i' THEN 'left out'
         WHEN rls_applies AND NOT rls_opted_in THEN 'left out'
         WHEN NOT can_manage THEN 'needs its owner'
         WHEN rls_applies THEN 'keyed, read-all policy'
         ELSE 'keyed'
       END AS decision,
       CASE
         WHEN relreplident = 'n' THEN 'its replica identity is NOTHING'
         WHEN NOT has_pk AND relreplident <> 'i' THEN 'no primary key or replica identity index (it can join later as insert-only)'
         WHEN rls_applies AND NOT rls_opted_in THEN 'row-level security hides rows from the CDC role, and the owner didn''t opt it in'
         WHEN NOT can_manage THEN 'run this script as its owner ' || quote_ident(owner) || ', or GRANT ' || quote_ident(owner) || ' TO ' || quote_ident(current_user)
         WHEN rls_applies THEN 'the owner opted in: the CDC role reads every row, past row-level security'
         ELSE ''
       END AS reason
  FROM judged
UNION ALL
SELECT s, t, NULL, 'left out', 'not found (a table, or a partitioned table''s root)' FROM missing;
SELECT schema_name, table_name, decision, reason FROM md_cdc_setup_tables ORDER BY 1, 2;"""

_READY = """SELECT coalesce((SELECT bool_and(ok) FROM md_cdc_setup_server WHERE blocking), false)
   AND coalesce((SELECT bool_and(ok) FROM md_cdc_setup_existing), true)
   AND NOT EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision = 'needs its owner')
   AND EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%') AS md_cdc_ready"""

_NOT_READY = (
    "Stopped before any change. If a server setting says NOT READY, the server is not ready: do the "
    "server checklist first, then run the script again. An existing object or a table owner that "
    "does not fit is named above. With no keyed table there is nothing to capture."
)

_ROLE = """DO $md_cdc$
DECLARE v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN
    EXECUTE format('CREATE ROLE %I LOGIN', v_role);
  END IF;
END
$md_cdc$;"""

_GRANTS = """DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_provider text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'provider');
  r record;
BEGIN
  IF v_provider IN ('rds', 'aurora') THEN
    EXECUTE format('GRANT rds_replication TO %I', v_role);
  ELSE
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

_EXTRA_TABLES = """SELECT count(*) = 0 AS md_cdc_pub_fits
  FROM pg_publication_tables p, md_cdc_setup_input i
 WHERE i.kind = 'publication' AND p.pubname = i.a
   AND (p.schemaname, p.tablename) NOT IN (SELECT schema_name, table_name FROM md_cdc_setup_tables
                                           WHERE decision LIKE 'keyed%')
   AND (p.schemaname, p.tablename) NOT IN (SELECT a, b FROM md_cdc_setup_input WHERE kind = 'heartbeat')"""

_SUMMARY = """SELECT p.schemaname AS schema_name, p.tablename AS table_name, 'published' AS state
  FROM pg_publication_tables p, md_cdc_setup_input i
 WHERE i.kind = 'publication' AND p.pubname = i.a ORDER BY 1, 2;"""


def dba_script_pieces(answers):
    if answers.mode != "primary":
        raise SetupUnsupported(REPLICA)
    return [
        Piece("meta", "\\set ON_ERROR_STOP on"),
        Piece("meta", f"\\connect {psql_quoted(answers.database)}"),
        Piece("sql", "SET standard_conforming_strings = on;\nSELECT current_database();"),
        Piece("sql", "-- Phase 1, read-only: what this script will do.\n" + _inputs(answers)),
        Piece("sql", "-- The server settings the CDC role needs.\n" + _SERVER),
        Piece(
            "sql",
            "-- CDC objects that already exist (a re-run checks them).\n"
            + _EXISTING
            + "\nSELECT item, CASE WHEN ok THEN 'ok' ELSE 'DOESN''T FIT' END AS status, detail"
            + " FROM md_cdc_setup_existing;",
        ),
        Piece("sql", "-- A decision per table.\n" + _TABLES),
        Piece("gate", _READY, "md_cdc_ready", _NOT_READY),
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
        Piece("password", answers.role),
        Piece("sql", _GRANTS),
        Piece("sql", _HEARTBEAT),
        Piece("sql", _POLICIES),
        Piece("sql", _PUBLICATION),
        Piece("sql", "COMMIT;\n" + _SUMMARY),
    ]


def render(pieces):
    out = []
    for p in pieces:
        if p.kind in ("meta", "sql"):
            out.append(p.text)
        elif p.kind == "gate":
            assert "'" not in p.message, "psql echoes the message in single quotes"
            out.append(
                f"{p.text} \\gset\n\\if :{p.var}\n\\else\n  \\echo {literal(p.message)}\n  \\quit\n\\endif"
            )
        elif p.kind == "prompt":
            out.append(
                f"\\prompt {literal(p.text)} {p.var}\n"
                f"SELECT lower(btrim(:'{p.var}')) = 'yes' AS md_cdc_apply \\gset\n"
                "\\if :md_cdc_apply\n\\else\n  \\echo 'Nothing was changed.'\n  \\quit\n\\endif"
            )
        elif p.kind == "password":
            out.append(
                f"-- Type the CDC role's password at this prompt (psql doesn't show it).\n"
                f"\\password {psql_quoted(p.text)}"
            )
        else:
            raise ValueError(p.kind)
    head = (
        "-- The CDC setup script for one PostgreSQL source (docs/setup.md, stop B). Run it as an admin\n"
        "-- with psql. It holds no password: psql asks for the CDC role's when it gets there.\n"
        "-- Phase 1 changes nothing and asks before phase 2. It's safe to run again.\n"
    )
    return head + "\n\n".join(out) + "\n"


def dba_script(answers):
    return render(dba_script_pieces(answers))
