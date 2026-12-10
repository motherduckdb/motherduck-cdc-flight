-- The CDC setup script for one PostgreSQL source (docs/setup.md, stop B). Run it as an admin
-- with psql. It holds no password: psql asks for the CDC role's when it gets there.
-- Phase 1 changes nothing and asks before phase 2. It's safe to run again.
\set ON_ERROR_STOP on

\connect "shop"

SET standard_conforming_strings = on;
SELECT current_database();

-- Phase 1, read-only: what this script will do.
CREATE TEMP TABLE md_cdc_setup_input (kind text NOT NULL, a text NOT NULL, b text);
INSERT INTO md_cdc_setup_input (kind, a, b) VALUES
  ('role', 'cdc_shop', NULL),
  ('provider', 'rds', NULL),
  ('publication', 'md_cdc_shop_pub', NULL),
  ('heartbeat', 'public', 'md_cdc_heartbeat'),
  ('table', 'public', 'orders'),
  ('table', 'sales', '*');

-- The server settings the CDC role needs.
CREATE TEMP TABLE md_cdc_setup_server AS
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
  ('slots', (SELECT free_slots FROM s)::text || ' free', '2 free',
   (SELECT free_slots >= 2 FROM s), true),
  ('senders', (SELECT free_senders FROM s)::text || ' free', '3 free',
   (SELECT free_senders >= 3 FROM s), true),
  ('wal_cap', (SELECT wal_cap FROM s), 'a cap below the storage (a warning only)',
   (SELECT wal_cap <> '-1' FROM s), false)
) AS v(item, value, needs, ok, blocking);
SELECT item, value, needs, CASE WHEN ok THEN 'ok' WHEN blocking THEN 'NOT READY' ELSE 'warning' END AS status
  FROM md_cdc_setup_server;

-- CDC objects that already exist (a re-run checks them).
CREATE TEMP TABLE md_cdc_setup_existing (item text, ok boolean, detail text);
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
$md_cdc$;
SELECT item, CASE WHEN ok THEN 'ok' ELSE 'DOESN''T FIT' END AS status, detail FROM md_cdc_setup_existing;

-- A decision per table.
CREATE TEMP TABLE md_cdc_setup_tables AS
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
SELECT schema_name, table_name, decision, reason FROM md_cdc_setup_tables ORDER BY 1, 2;

SELECT coalesce((SELECT bool_and(ok) FROM md_cdc_setup_server WHERE blocking), false)
   AND coalesce((SELECT bool_and(ok) FROM md_cdc_setup_existing), true)
   AND NOT EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision = 'needs its owner')
   AND EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%') AS md_cdc_ready \gset
\if :md_cdc_ready
\else
  \echo 'Stopped before any change. If a server setting says NOT READY, the server is not ready: do the server checklist first, then run the script again. An existing object or a table owner that does not fit is named above. With no keyed table there is nothing to capture.'
  \quit
\endif

SELECT count(*) = 0 AS md_cdc_pub_fits
  FROM pg_publication_tables p, md_cdc_setup_input i
 WHERE i.kind = 'publication' AND p.pubname = i.a
   AND (p.schemaname, p.tablename) NOT IN (SELECT schema_name, table_name FROM md_cdc_setup_tables
                                           WHERE decision LIKE 'keyed%')
   AND (p.schemaname, p.tablename) NOT IN (SELECT a, b FROM md_cdc_setup_input WHERE kind = 'heartbeat') \gset
\if :md_cdc_pub_fits
\else
  \echo 'Stopped before any change: the publication already holds tables beyond the keyed tables and the heartbeat. Remove them, or choose those tables too, then run the script again.'
  \quit
\endif

\prompt 'Apply these decisions? (yes/no) ' md_cdc_answer
SELECT lower(btrim(:'md_cdc_answer')) = 'yes' AS md_cdc_apply \gset
\if :md_cdc_apply
\else
  \echo 'Nothing was changed.'
  \quit
\endif

-- Phase 2: the changes, in one transaction.
BEGIN;
SET LOCAL password_encryption = 'scram-sha-256';

DO $md_cdc$
DECLARE v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN
    EXECUTE format('CREATE ROLE %I LOGIN', v_role);
  END IF;
END
$md_cdc$;

-- Type the CDC role's password at this prompt (psql doesn't show it).
\password "cdc_shop"

DO $md_cdc$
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
$md_cdc$;

DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  v_s text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'heartbeat');
  v_t text := (SELECT b FROM md_cdc_setup_input WHERE kind = 'heartbeat');
BEGIN
  EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (id text PRIMARY KEY, marker text NOT NULL)', v_s, v_t);
  EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', v_s, v_role);
  EXECUTE format('GRANT SELECT, INSERT, UPDATE ON %I.%I TO %I', v_s, v_t, v_role);
END
$md_cdc$;

DO $md_cdc$
DECLARE
  v_role text := (SELECT a FROM md_cdc_setup_input WHERE kind = 'role');
  r record;
BEGIN
  FOR r IN SELECT schema_name, table_name FROM md_cdc_setup_tables WHERE decision = 'keyed, read-all policy' LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = r.schema_name AND tablename = r.table_name
                   AND policyname = 'md_cdc_read_all') THEN
      EXECUTE format('CREATE POLICY md_cdc_read_all ON %I.%I FOR SELECT TO %I USING (true)',
                     r.schema_name, r.table_name, v_role);
    END IF;
  END LOOP;
END
$md_cdc$;

DO $md_cdc$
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
$md_cdc$;

COMMIT;
SELECT p.schemaname AS schema_name, p.tablename AS table_name, 'published' AS state
  FROM pg_publication_tables p, md_cdc_setup_input i
 WHERE i.kind = 'publication' AND p.pubname = i.a ORDER BY 1, 2;
