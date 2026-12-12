"""The Setup Flight's owner-only records in `cdc_deploy`: its drafts, its runs,
its previews and its per-source lease. `cdc_deploy` is never shared and the Dive never reads it;
only the owner's token writes it.

The DDL lives here, in core: deploy/deploy_store.py (the deploy file's table) and
core/ops/deploy_cleanup.py (delete-source's cleanup) name the same tables. Every statement binds
its values; a TIMESTAMPTZ is read as text.
"""

import hashlib
import json

import duckdb

from cdc_flight.core.runtime.config import quoted

DATABASE = "cdc_deploy"
TABLES = {
    # Append-only drafts, one per (source, sha256 of its canonical content).
    "setup": "source_id VARCHAR, draft_sha256 VARCHAR, created_at TIMESTAMPTZ, created_by VARCHAR, "
    "answers VARCHAR, toml VARCHAR, ca_files VARCHAR, script VARCHAR, script_sha256 VARCHAR, "
    "checklist VARCHAR, preflight_flight_id VARCHAR, PRIMARY KEY(source_id, draft_sha256)",
    # Every run's full inputs and result (the owner's record; cdc_ops gets public.py's).
    "setup_runs": "run_id VARCHAR PRIMARY KEY, source_id VARCHAR, action VARCHAR, "
    'dry_run BOOLEAN, inputs VARCHAR, result VARCHAR, "at" TIMESTAMPTZ, "by" VARCHAR',
    # action_base's previews, plus the source they're for.
    "setup_previews": "id VARCHAR PRIMARY KEY, source_id VARCHAR, action VARCHAR, "
    "inputs_hash VARCHAR, created_at TIMESTAMPTZ, used_at TIMESTAMPTZ, used_by VARCHAR, "
    "actor VARCHAR, decided VARCHAR",
    "setup_leases": "source_id VARCHAR PRIMARY KEY, holder VARCHAR, until TIMESTAMPTZ",
}


def prefix(database=DATABASE):
    return f"{quoted(database)}.main."


def ensure(con, database=DATABASE):
    """Create the setup tables that are missing. The database itself is bootstrap's to create."""
    for table, columns in TABLES.items():
        con.execute(f"CREATE TABLE IF NOT EXISTS {prefix(database)}{table} ({columns})")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def draft_sha256(answers, toml, ca_files, script):
    """The draft's identity: sha256 of the canonical JSON of {answers, toml, ca_files, script}."""
    content = dict(answers=answers, toml=toml, ca_files=ca_files, script=script)
    return hashlib.sha256(canonical(content).encode()).hexdigest()


DRAFT_COLUMNS = (
    "source_id, draft_sha256, CAST(created_at AS VARCHAR), created_by, answers, toml, ca_files, "
    "script, script_sha256, checklist, preflight_flight_id"
)
DRAFT_FIELDS = (
    "source_id",
    "draft_sha256",
    "created_at",
    "created_by",
    "answers",
    "toml",
    "ca_files",
    "script",
    "script_sha256",
    "checklist",
    "preflight_flight_id",
)


def add_draft(
    con, source_id, by, *, answers, toml, ca_files, script, checklist,
    preflight_flight_id=None, database=DATABASE,
):  # fmt: skip
    """Store a draft unless the same one is stored: (draft_sha256, written). Rows are only ever
    inserted (append-only): which draft is current is the run log's to say (current)."""
    digest = draft_sha256(answers, toml, ca_files, script)
    written = con.execute(
        f"INSERT INTO {prefix(database)}setup (source_id, draft_sha256, created_at, created_by, "
        "answers, toml, ca_files, script, script_sha256, checklist, preflight_flight_id) "
        "VALUES (?, ?, current_timestamp, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
        [
            source_id,
            digest,
            by,
            canonical(answers),
            toml,
            canonical(ca_files),
            script,
            hashlib.sha256(script.encode()).hexdigest(),
            canonical(checklist),
            preflight_flight_id,
        ],
    ).fetchone()
    return digest, bool(written and written[0])


def draft(con, source_id, digest, database=DATABASE):
    """One stored draft as a dict (JSON columns decoded), or None."""
    row = con.execute(
        f"SELECT {DRAFT_COLUMNS} FROM {prefix(database)}setup WHERE source_id = ? "
        "AND draft_sha256 = ?",
        [source_id, digest],
    ).fetchone()
    if row is None:
        return None
    stored = dict(zip(DRAFT_FIELDS, row))
    for key in ("answers", "ca_files", "checklist"):
        stored[key] = json.loads(stored[key] or "null")
    return stored


# The run log decides what's current: setup rows are append-only, so drafting A, then B, then A
# again makes A current by its newest run, not by a row's age. Ordered by "at", then run_id; the
# per-source lease serializes a source's runs, so the order is unambiguous.
_NEWEST = (
    "SELECT json_extract_string(result, '$.{field}') FROM {table} WHERE source_id = ? "
    "AND NOT dry_run AND action IN ({actions}) "
    "AND json_extract_string(result, '$.{field}') IS NOT NULL{extra} "
    'ORDER BY "at" DESC, run_id DESC LIMIT 1'
)


def _newest(con, source_id, field, actions, extra="", database=DATABASE):
    row = con.execute(
        _NEWEST.format(
            field=field,
            table=f"{prefix(database)}setup_runs",
            actions=", ".join(f"'{a}'" for a in actions),
            extra=extra,
        ),
        [source_id],
    ).fetchone()
    return row[0] if row else None


def current(con, source_id, database=DATABASE):
    """(the current draft as a dict, or None; the Preflight Flight's id, or None).

    The draft: the one named by the newest successful real draft or check run (check names the
    revision it wrote). The Flight: the one named by the newest real check run that created or
    updated it, whatever that check's result, so a failed or waiting check can't hide it from
    discard."""
    digest = _newest(
        con, source_id, "draft_sha256", ("draft", "check"),
        " AND json_extract_string(result, '$.status') = 'done'", database,
    )  # fmt: skip
    flight = _newest(con, source_id, "preflight_flight_id", ("check",), "", database)
    stored = draft(con, source_id, digest, database) if digest else None
    if stored is not None:
        stored["preflight_flight_id"] = flight
    return stored, flight


# start's record of the Flights it creates (name before, id after), in a row of its own per run.
START_CREATED = "start_created"


def started(con, source_id, database=DATABASE):
    """What real start runs did for this source: {ran, reached_preflight, flights}. `ran`: a start
    began to deploy (it records each Flight before creating it). `flights`: each
    Flight any start created or began to create, as {name, flight_id} (id None if its creation
    didn't finish). `reached_preflight` is true unless every start that ran stopped at the deploy
    (a start whose own record is missing, a crash, counts as having reached it: the guarded slot
    drop is harmless if there's no slot)."""
    rows = con.execute(
        f"SELECT action, result FROM {prefix(database)}setup_runs WHERE source_id = ? "
        "AND NOT dry_run AND action IN ('start', ?)",
        [source_id, START_CREATED],
    ).fetchall()
    flights, codes, created_runs = {}, [], 0
    for action, result in rows:
        value = json.loads(result or "{}")
        if action == START_CREATED:
            created_runs += 1
            for entry in value.get("created") or ():
                if entry.get("flight_id") or entry["name"] not in flights:
                    flights[entry["name"]] = entry.get("flight_id")
        elif value.get("status") not in ("refused", "busy"):
            # A refused or busy start changed nothing; only a start that rolled forward counts.
            codes.append(value.get("code"))
    ran = created_runs > 0
    reached = ran and (len(codes) < created_runs or any(c != "start_failed_deploy" for c in codes))
    return dict(
        ran=ran,
        reached_preflight=reached,
        flights=[dict(name=n, flight_id=i) for n, i in sorted(flights.items())],
    )


def record_run(con, run_id, source_id, action, dry_run, inputs, result, by, database=DATABASE):
    """The run's full record: owner-only. A repeated run id replaces its row."""
    con.execute(
        f"INSERT OR REPLACE INTO {prefix(database)}setup_runs "
        '(run_id, source_id, action, dry_run, inputs, result, "at", "by") '
        "VALUES (?, ?, ?, ?, ?, ?, current_timestamp, ?)",
        [run_id, source_id, action, dry_run, canonical(inputs), canonical(result), by],
    )


def take_lease(con, source_id, holder, ttl_s, database=DATABASE):
    """The per-source setup lease: True when this run holds it (free, expired or already its
    own), False when another holder's is live. A concurrent taker's conflict reads as False."""
    table = f"{prefix(database)}setup_leases"
    try:
        con.execute("BEGIN TRANSACTION")
        row = con.execute(
            f"SELECT holder, until > current_timestamp FROM {table} WHERE source_id = ?",
            [source_id],
        ).fetchone()
        if row is not None and row[0] != holder and row[1]:
            con.execute("ROLLBACK")
            return False
        con.execute(
            f"INSERT OR REPLACE INTO {table} (source_id, holder, until) "
            "VALUES (?, ?, current_timestamp + to_seconds(?))",
            [source_id, holder, int(ttl_s)],
        )
        con.execute("COMMIT")
        return True
    except duckdb.TransactionException:
        try:
            con.execute("ROLLBACK")
        except duckdb.Error:
            pass
        return False


def release_lease(con, source_id, holder, database=DATABASE):
    """Best effort: drop this run's lease (an expired one lapses by itself)."""
    try:
        con.execute(
            f"DELETE FROM {prefix(database)}setup_leases WHERE source_id = ? AND holder = ?",
            [source_id, holder],
        )
    except duckdb.Error:
        pass


def delete_source(con, source_id, database=DATABASE):
    """discard: the source's drafts, runs, previews and lease. The discard's own run is recorded
    after this, and cdc_ops.audit keeps the public record."""
    for table in ("setup", "setup_runs", "setup_previews", "setup_leases"):
        con.execute(f"DELETE FROM {prefix(database)}{table} WHERE source_id = ?", [source_id])
