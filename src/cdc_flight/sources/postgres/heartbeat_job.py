"""The heartbeat job of a read-replica source: the pg_cron job on the primary that writes the
source's heartbeat row once a minute, so the standby sees primary activity (a slot on a standby
waits for it). One place for its name and SQL, shared by preflight's text for the primary
(standby.primary_setup_sql), delete-source's DBA lines and the Setup Flight's DBA script. Every
statement here is printed for a DBA, never run by a Flight.

- The job is `md_cdc_heartbeat_<source>`, and it writes the row `external:<source>`.
- Its marker is explicit UTC ISO 8601 (`2026-12-15T10:20:30.123456Z`), never
  `clock_timestamp()::text`, whose form follows the job session's DateStyle and time zone.
  Ingest's reader accepts both forms, since sources set up by hand keep the old one.
- pg_cron identifies a job by (name, user): `cron.schedule` by the same admin updates the job,
  by another admin makes a second one, and `cron.unschedule(name)` acts only on the caller's own
  job. The unschedule is guarded, so it's safe where pg_cron was never installed.
"""

from cdc_flight.core.runtime.config import identifier, table_name

SCHEDULE = "* * * * *"
MARKER = "to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')"
JOB_TAG = "$md_cdc_job$"


def job_name(source_id):
    """The source's heartbeat job: md_cdc_heartbeat_<source>."""
    return f"md_cdc_heartbeat_{identifier(source_id)}"


def upsert_sql(heartbeat, source_id):
    """The job's statement: upsert the row `external:<source>` of `heartbeat` (schema.table)
    with the UTC marker."""
    schema, name = table_name(heartbeat)
    return (
        f"INSERT INTO {schema}.{name} (id, marker) "
        f"VALUES ('external:{identifier(source_id)}', {MARKER}) "
        "ON CONFLICT (id) DO UPDATE SET marker = excluded.marker"
    )


def job_quote(body):
    """`body` in the job's dollar quotes. The body is built from checked identifiers only, so
    the tag can't occur in it; if it ever did, refuse rather than print SQL that ends early."""
    if JOB_TAG in body:
        raise ValueError(f"the job's body contains its quote tag {JOB_TAG}")
    return f"{JOB_TAG} {body} {JOB_TAG}"


def schedule_sql(heartbeat, source_id):
    """Schedule (or, for the same admin, update) the source's heartbeat job."""
    return (
        f"SELECT cron.schedule('{job_name(source_id)}', '{SCHEDULE}', "
        f"{job_quote(upsert_sql(heartbeat, source_id))});"
    )


def unschedule_sql(source_id):
    """Unschedule the caller's own heartbeat job, if pg_cron is installed and the job exists:
    a DO block that does nothing otherwise, so a script under ON_ERROR_STOP goes on. The IFs
    are nested: the inner one reads cron.job, which is only planned once it exists. Quoted with
    the job's own tag: this module imports nothing that drops (preflight and ingest import it,
    through standby)."""
    job = job_name(source_id)
    body = (
        "BEGIN\n"
        "  IF to_regclass('cron.job') IS NOT NULL THEN\n"
        f"    IF EXISTS (SELECT 1 FROM cron.job WHERE jobname = '{job}'"
        " AND username = current_user) THEN\n"
        f"      PERFORM cron.unschedule('{job}');\n"
        "    END IF;\n"
        "  END IF;\n"
        "END"
    )
    return f"DO {job_quote(body)};"
