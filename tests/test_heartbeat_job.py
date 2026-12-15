"""The read replica's heartbeat job (sources/postgres/heartbeat_job.py): its name and SQL, shared by
preflight's text for the primary, delete-source and the Setup Flight's DBA script; delete-source's
lines for the job and the source's default role; and the marker's two forms, both read by ingest.
The PostgreSQL tests run the printed SQL; pg_cron isn't in the test images, so a stand-in `cron`
schema plays its part where one is needed."""

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import psycopg2
import pytest

from cdc_flight.core.actions import delete_source as ds
from cdc_flight.sources.postgres import heartbeat_job as job
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.capture_objects import role_drop_statement
from cdc_flight.sources.postgres.slots import _marker_time

UPSERT = (
    "INSERT INTO public.md_cdc_heartbeat (id, marker) VALUES ('external:shop', "
    "to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')) "
    "ON CONFLICT (id) DO UPDATE SET marker = excluded.marker"
)


def test_the_job_name_is_todays():
    """Byte-identical to the name sources set up by hand already use (docs/read-replica.md)."""
    assert job.job_name("shop") == "md_cdc_heartbeat_shop"
    for bad in ("Shop", "a'b", "x; DROP", ""):
        with pytest.raises(ValueError):
            job.job_name(bad)


def test_the_upsert_writes_the_external_row_with_a_utc_marker():
    assert job.upsert_sql("public.md_cdc_heartbeat", "shop") == UPSERT
    with pytest.raises(ValueError):
        job.upsert_sql("md_cdc_heartbeat", "shop")  # not schema-qualified


def test_the_schedule_dollar_quotes_the_upsert_with_its_own_tag():
    assert job.schedule_sql("public.md_cdc_heartbeat", "shop") == (
        f"SELECT cron.schedule('md_cdc_heartbeat_shop', '* * * * *', $md_cdc_job$ {UPSERT} "
        "$md_cdc_job$);"
    )


def test_a_body_containing_the_tag_is_refused():
    with pytest.raises(ValueError, match="quote tag"):
        job.job_quote("SELECT '$md_cdc_job$'")


def test_the_unschedule_is_a_guarded_do_block_for_the_callers_own_job():
    statement = job.unschedule_sql("shop")
    assert statement.startswith("DO $md_cdc_job$ ") and statement.endswith(" $md_cdc_job$;")
    assert "to_regclass('cron.job') IS NOT NULL" in statement
    assert "jobname = 'md_cdc_heartbeat_shop' AND username = current_user" in statement
    assert "PERFORM cron.unschedule('md_cdc_heartbeat_shop');" in statement
    # The read of cron.job is inside the guard, never in the same expression.
    assert statement.index("to_regclass") < statement.index("FROM cron.job")


def test_primary_setup_sql_schedules_through_the_shared_builder():
    config = SimpleNamespace(
        heartbeat="public.md_cdc_heartbeat", publication="md_cdc_shop_pub", source_id="shop"
    )
    from cdc_flight.sources.postgres.standby import primary_setup_sql

    text = primary_setup_sql(config, ["public.t"])
    assert job.schedule_sql("public.md_cdc_heartbeat", "shop") + "\n" in text


# The marker's two forms: ingest reads both ---------------------------------------------------


@pytest.mark.parametrize(
    "marker",
    [
        "2026-12-15T10:20:30.123456Z",  # the job's UTC form (setup's script, preflight's text)
        "2026-12-15 10:20:30.123456+00",  # clock_timestamp()::text, ISO DateStyle in UTC
    ],
)
def test_ingest_reads_both_marker_forms_as_the_same_instant(marker):
    assert _marker_time(marker) == "2026-12-15T10:20:30.123456+00:00"


def test_an_unparseable_marker_reads_none():
    assert _marker_time("Tue Dec 15 10:20:30.123456 2026 UTC") is None


# delete-source's lines --------------------------------------------------------------------------


class _Found:
    """Capture objects with a publication and a heartbeat the DBA must handle, as `role`."""

    def __init__(self, role):
        self.role = role
        self.pg = PostgresAdapter()

    def capture_objects(self, pg, config):
        return dict(
            database="db", role=self.role, can_replicate=True,
            slots={config.slot: ("pgoutput", "db", False, 0)}, publication=[(False,)],
            heartbeat=[(False,)], heartbeat_shared=dict(publications=[], rows=0),
        )  # fmt: skip

    def __getattr__(self, name):
        return getattr(self.pg, name)


def observe(role, writer="self"):
    config = SimpleNamespace(
        heartbeat="public.md_cdc_heartbeat", source_id="shop", publication="md_cdc_shop_pub",
        slot="md_cdc_shop", heartbeat_writer=writer,
    )  # fmt: skip
    created = dict(slot=True, publication=False, heartbeat=False)
    return ds.observe(None, config, 1, "md_cdc_shop", None, created, adapter=_Found(role))


ROLE_LINE = (
    "-- The database role cdc_shop this source connected as (drop it once nothing else uses it).\n"
    + role_drop_statement("cdc_shop")
)


def test_a_source_connected_as_its_default_role_prints_the_roles_drop_last():
    """The approved comment, then the guarded block setup's discard prints."""
    dba = observe("cdc_shop")["dba"]
    assert dba[-1] == ROLE_LINE
    assert dba[0] == 'DROP PUBLICATION "md_cdc_shop_pub";'


@pytest.mark.parametrize("role", ["shop_reader", "postgres", None])
def test_a_source_connected_as_another_role_prints_no_role_line(role):
    """Another role may serve other sources: left in place, as setup leaves a named role."""
    dba = observe(role)["dba"]
    assert not any("DROP ROLE" in d or "database role" in d for d in dba)
    assert len(dba) == 2  # the publication and the heartbeat


def test_a_read_replica_source_prints_the_primarys_lines_in_order():
    dba = observe("cdc_shop", writer="external")["dba"]
    assert dba[0] == (
        "on the primary, as the admin that scheduled the heartbeat job: "
        + job.unschedule_sql("shop")
    )
    assert dba[1] == 'on the primary: DROP PUBLICATION "md_cdc_shop_pub";'
    assert dba[2].startswith("on the primary: DO ") and "md_cdc_heartbeat" in dba[2]
    assert dba[3] == "on the primary: " + ROLE_LINE
    assert len(dba) == 4


# On PostgreSQL ------------------------------------------------------------------------------------


@pytest.fixture
def con(private_pg_database):
    con = psycopg2.connect(private_pg_database)
    con.autocommit = True
    yield con
    con.close()


def run(con, sql, args=None):
    with con.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else None


def test_the_unschedule_runs_where_pg_cron_was_never_installed(con):
    """No cron schema at all, so a plain read of cron.job would error and ON_ERROR_STOP
    would skip every later line."""
    assert run(con, "SELECT to_regclass('cron.job')") == [(None,)]
    run(con, job.unschedule_sql("shop"))


@pytest.fixture
def stand_in_cron(con):
    """A stand-in for pg_cron's catalog: cron.job with its (jobname, username) and an unschedule
    that, like pg_cron's, raises for a job the caller doesn't own."""
    run(con, "CREATE SCHEMA cron")
    run(con, "CREATE TABLE cron.job (jobid serial, jobname text, username text, command text)")
    run(
        con,
        "CREATE FUNCTION cron.unschedule(name text) RETURNS boolean LANGUAGE plpgsql AS $f$ BEGIN "
        "DELETE FROM cron.job WHERE jobname = name AND username = current_user; "
        "IF NOT FOUND THEN RAISE EXCEPTION 'could not find valid entry for job ''%''', name; "
        "END IF; RETURN true; END $f$",
    )
    yield con


def test_the_unschedule_removes_the_callers_job_and_leaves_another_admins(stand_in_cron):
    con = stand_in_cron
    (me,) = run(con, "SELECT current_user")[0]
    other = f"admin_{uuid.uuid4().hex[:8]}"
    run(con, "INSERT INTO cron.job (jobname, username) VALUES (%s, %s), (%s, %s), (%s, %s)",
        ["md_cdc_heartbeat_shop", me, "md_cdc_heartbeat_shop", other,
         "md_cdc_heartbeat_other", me])  # fmt: skip
    run(con, job.unschedule_sql("shop"))
    left = run(con, "SELECT jobname, username FROM cron.job ORDER BY 1, 2")
    assert left == sorted([("md_cdc_heartbeat_shop", other), ("md_cdc_heartbeat_other", me)])
    run(con, job.unschedule_sql("shop"))  # again: nothing of mine left, no error


def test_the_upsert_writes_a_utc_marker_whatever_the_session_settings(con):
    """The marker's form can't depend on the job session's DateStyle or time zone."""
    run(con, "CREATE TABLE public.md_cdc_heartbeat (id text PRIMARY KEY, marker text NOT NULL)")
    run(con, "SET DateStyle = 'SQL, DMY'")
    run(con, "SET TimeZone = 'America/Los_Angeles'")
    before = datetime.now(UTC)
    run(con, job.upsert_sql("public.md_cdc_heartbeat", "shop"))
    run(con, job.upsert_sql("public.md_cdc_heartbeat", "shop"))  # the update path
    rows = run(con, "SELECT id, marker FROM public.md_cdc_heartbeat")
    assert [r[0] for r in rows] == ["external:shop"]
    marker = rows[0][1]
    assert marker.endswith("Z") and "T" in marker
    parsed = datetime.fromisoformat(_marker_time(marker))
    assert before - timedelta(seconds=5) <= parsed <= datetime.now(UTC) + timedelta(seconds=5)


def test_the_scheduled_command_is_the_upsert_and_runs(stand_in_cron):
    """The printed schedule parses, and what pg_cron would store and run is the upsert itself."""
    con = stand_in_cron
    run(
        con,
        "CREATE FUNCTION cron.schedule(name text, schedule text, command text) RETURNS bigint "
        "LANGUAGE sql AS $f$ INSERT INTO cron.job (jobname, username, command) "
        "VALUES (name, current_user, command) RETURNING jobid $f$",
    )
    run(con, "CREATE TABLE public.md_cdc_heartbeat (id text PRIMARY KEY, marker text NOT NULL)")
    run(con, job.schedule_sql("public.md_cdc_heartbeat", "shop"))
    ((command,),) = run(con, "SELECT command FROM cron.job WHERE jobname = 'md_cdc_heartbeat_shop'")
    assert command.strip() == UPSERT
    run(con, command)
    assert run(con, "SELECT id FROM public.md_cdc_heartbeat") == [("external:shop",)]
