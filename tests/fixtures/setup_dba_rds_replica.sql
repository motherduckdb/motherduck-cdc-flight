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
  ('slot', 'md_cdc_shop', NULL),
  ('job', 'md_cdc_heartbeat_shop', NULL),
  ('table', 'public', 'orders'),
  ('table', 'sales', '*');

-- The server settings the CDC role needs.
CREATE TEMP TABLE md_cdc_setup_cron (setting text, readable boolean);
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
$md_cdc$;
DO $md_cdc$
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
$md_cdc$;
SELECT item, CASE WHEN ok THEN 'ok' ELSE 'DOESN''T FIT' END AS status, CASE WHEN ok THEN NULL ELSE detail END AS detail FROM md_cdc_setup_existing;

-- A decision per table.
CREATE TEMP TABLE md_cdc_setup_tables AS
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
SELECT schema_name, table_name, decision, reason FROM md_cdc_setup_tables ORDER BY 1, 2;

SELECT NOT EXISTS (SELECT 1 FROM pg_roles
                   WHERE rolname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'role')) AS md_cdc_new_role \gset

SELECT coalesce((SELECT bool_and(ok) FROM md_cdc_setup_server WHERE blocking), false)
   AND NOT EXISTS (SELECT 1 FROM md_cdc_setup_existing WHERE ok IS NOT TRUE)
   AND NOT EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision = 'needs its owner')
   AND EXISTS (SELECT 1 FROM md_cdc_setup_tables WHERE decision LIKE 'keyed%') AS md_cdc_ready \gset
\if :md_cdc_ready
\else
  \echo 'Stopped before any change. If a server setting says NOT READY, the server is not ready: do the server checklist first, then run the script again. An existing object or a table owner that does not fit is named above. With no keyed table there is nothing to capture. In replica mode, run this script on the primary: the read replica can''t be written.'
  \quit
\endif

SELECT count(*) = 0 AS md_cdc_pub_fits
  FROM pg_publication_tables p
 WHERE p.pubname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication')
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
    IF (SELECT a FROM md_cdc_setup_input WHERE kind = 'provider') IN ('rds', 'aurora') THEN
      EXECUTE format('CREATE ROLE %I LOGIN', v_role);
    ELSE
      -- One statement, as Supabase's own guide does (and what PostgreSQL 16+ lets a CREATEROLE
      -- admin with REPLICATION do).
      EXECUTE format('CREATE ROLE %I LOGIN REPLICATION', v_role);
    END IF;
  END IF;
END
$md_cdc$;

\if :md_cdc_new_role
  -- Type the CDC role's password at this prompt (psql doesn't show it).
  \password "cdc_shop"
\else
  \echo 'The CDC role already exists: its password is unchanged.'
\endif

DO $md_cdc$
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
$md_cdc$;

DO $md_cdc$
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
  FROM pg_publication_tables p
 WHERE p.pubname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication') ORDER BY 1, 2;

-- The heartbeat job on the primary: it writes the heartbeat table every minute.
CREATE EXTENSION IF NOT EXISTS pg_cron;
SELECT cron.schedule('md_cdc_heartbeat_shop', '* * * * *', $md_cdc_job$ INSERT INTO public.md_cdc_heartbeat (id, marker) VALUES ('external:shop', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')) ON CONFLICT (id) DO UPDATE SET marker = excluded.marker $md_cdc_job$);
SELECT jobname, schedule, active FROM cron.job WHERE jobname = 'md_cdc_heartbeat_shop' AND username = current_user;
