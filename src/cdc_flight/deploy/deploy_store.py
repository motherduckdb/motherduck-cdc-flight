"""The deploy file in MotherDuck (docs/flights.md, "The deploy file in MotherDuck"): every
applied source file's exact text, kept by revision in the owner-only `cdc_deploy` database.

- `cdc_deploy` is never shared and never read by a Flight or the Dive. It isn't cdc_ops:
  cdc_ops is shared to the Dive's readers, and the file names hosts and secret names.
- A deploy never creates the database (docs/setup-manual.md, step 7 does, once); `ensure()` with
  `create_database=True` is for a setup tool that the owner approved to create it.
- `store()` runs in its own transaction, before the registry's: MotherDuck can't write two
  databases in one transaction, and a stored file without its registry rows is harmless
  (the next apply dedups by sha256), while registry rows without their file are not.
- Read and written with bound parameters only; a TIMESTAMPTZ is read as text (fetching one
  into Python needs pytz).
"""

import dataclasses
import hashlib
import json

DATABASE = "cdc_deploy"
TABLE = "deploy_files"
DEPLOY_FILES = {
    TABLE: "source_id VARCHAR,revision BIGINT,org VARCHAR,toml VARCHAR,toml_sha256 VARCHAR,"
    # {relative path: normalized PEM} for the CA files the deploy file names, so an export
    # plans byte-identically ({} when none).
    "ca_files VARCHAR,"
    # The approved plan's digest the apply ran with (--expect), and the file's package and
    # the deploy tool's release that applied it.
    "plan_digest VARCHAR,package VARCHAR,package_version VARCHAR,"
    "applied_at TIMESTAMPTZ,applied_by VARCHAR,"
    "PRIMARY KEY(source_id,revision)"
}
COLUMNS = (
    "source_id, revision, org, toml, toml_sha256, ca_files, plan_digest, package, "
    "package_version, CAST(date_trunc('second', applied_at) AS VARCHAR) AS applied_at, "
    "applied_by"
)


@dataclasses.dataclass(frozen=True)
class Revision:
    source_id: str
    revision: int
    org: str
    toml: str
    toml_sha256: str
    ca_files: dict
    plan_digest: str
    package: str
    package_version: str
    applied_at: str
    applied_by: str


def sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()


def _quoted(name):
    from cdc_flight.core.runtime.config import quoted

    return quoted(name)


class Store:
    """`cdc_deploy`.main.deploy_files over one connection (the deploy tool's md:, or a
    Flight's own)."""

    def __init__(self, con, database=DATABASE):
        self.con = con
        self.database = database
        self.table = f"{_quoted(database)}.main.{TABLE}"

    def attach(self):
        """True when attached; False only when MotherDuck confirms the database doesn't
        exist (attach_motherduck)."""
        from cdc_flight.core.apply.attach import attach_motherduck

        store = self.con.execute("SELECT current_database()").fetchone()[0]
        return attach_motherduck(self.con, store, self.database)

    def ensure(self, create_database=False):
        """Create the table if it's missing (and, only when asked, the database first).
        False when the database doesn't exist and wasn't to be created."""
        if create_database:
            self.con.execute(f"CREATE DATABASE IF NOT EXISTS {_quoted(self.database)}")
        if not self.attach():
            return False
        self.con.execute(f"CREATE TABLE IF NOT EXISTS {self.table} ({DEPLOY_FILES[TABLE]})")
        return True

    def _has_table(self):
        return bool(
            self.con.execute(
                "SELECT 1 FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
                "AND table_name = ?",
                [self.database, TABLE],
            ).fetchall()
        )

    def _read(self, where, params):
        cur = self.con.execute(f"SELECT {COLUMNS} FROM {self.table} WHERE {where}", params)
        names = [d[0] for d in cur.description]
        row = cur.fetchone()
        if row is None:
            return None
        values = dict(zip(names, row))
        values["ca_files"] = json.loads(values["ca_files"] or "{}")
        return Revision(**values)

    def sources(self):
        """{source id: its latest revision's number} for every source with a saved file, {}
        when there is no table yet; a failed read raises. Call attach() first. Saved files
        are what past applies deployed, not a list of installations: a deleted source's
        rows can outlive it, and a source deployed without cdc_deploy has none."""
        if not self._has_table():
            return {}
        rows = self.con.execute(
            f"SELECT source_id, max(revision) FROM {self.table} GROUP BY source_id "
            "ORDER BY source_id"
        ).fetchall()
        return dict(rows)

    def latest(self, source):
        """The source's latest revision, or None (none stored, or no table yet). Call
        attach() first."""
        if not self._has_table():
            return None
        return self._read("source_id = ? ORDER BY revision DESC LIMIT 1", [source])

    def revision(self, source, n):
        """Revision `n` of the source, or None."""
        if not self._has_table():
            return None
        return self._read("source_id = ? AND revision = ?", [source, n])

    def store(self, source, org, toml, ca_files, plan_digest, package, version, user):
        """Store `toml` (with `ca_files`) as the source's next revision unless both equal the
        latest's: 'written:revision N', 'unchanged:revision N' or 'skipped:no_database'. A
        concurrent store of the same revision fails on the primary key; the error is raised
        as is."""
        if not self.ensure():
            return "skipped:no_database"
        digest, cas = sha256(toml), json.dumps(ca_files, sort_keys=True)
        self.con.execute("BEGIN TRANSACTION")
        try:
            last = self.con.execute(
                f"SELECT revision, toml_sha256, ca_files FROM {self.table} WHERE source_id = ? "
                "ORDER BY revision DESC LIMIT 1",
                [source],
            ).fetchone()
            if last is not None and last[1] == digest and json.loads(last[2] or "{}") == ca_files:
                self.con.execute("COMMIT")
                return f"unchanged:revision {last[0]}"
            n = 1 if last is None else last[0] + 1
            self.con.execute(
                f"INSERT INTO {self.table} (source_id, revision, org, toml, toml_sha256, "
                "ca_files, plan_digest, package, package_version, applied_at, applied_by) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, current_timestamp, ?)",
                [source, n, org, toml, digest, cas, plan_digest, package, version, user],
            )  # fmt: skip
            self.con.execute("COMMIT")
        except BaseException:
            try:  # a failed COMMIT or a lost connection has no transaction left to roll back
                self.con.execute("ROLLBACK")
            except Exception:
                pass
            raise
        return f"written:revision {n}"
