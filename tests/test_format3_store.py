"""Format 3 in the store (dev-docs/log-format.md, format 3): the readers and the store accept
a format-3 change log, before any production path writes one (the cutover is a later
change). A format-3 store is built here as the cutover will record it (test_sql_fold_e2e
.as_format3).

- the same wire, ingested into a format-2 and a format-3 store and applied by both folds,
  gives identical mirrors, state and run results (fixed scenarios and seeded streams);
- a day table begun in format 2 takes format-3 rows (it gains `exclusion_hash`), and a
  page reading a format-2 day next to a format-3 one unions them by name;
- open_log, the reader's head and recovery read a format-3 store's binding and unit
  configuration back as format 3's, and a durable open format-3 prefix replays;
- the store refuses exclusion sets until column exclusion stores them, and refuses a
  format-3 chunk without format-3 descriptors;
- every command that opens the log records the release level (releases.LOG_READERS).
"""

import json
import random
from dataclasses import asdict, replace

import pgstream
import pytest
from srcscan import dotted, src_files
from test_format3_protocol import binding as binding3
from test_sql_fold_e2e import (
    FIXED,
    OID,
    TABLE,
    Side,
    random_script,
    run_pair,
)
from wire_spool import WireSpool as Spool

from cdc_flight.core.apply.exclusion import EXCLUSION
from cdc_flight.core.apply.mirror import FORMAT3
from cdc_flight.core.log import format3 as f3
from cdc_flight.core.log.ingest_log2 import _validate_chunk_rows
from cdc_flight.core.log.unit_store import encoded
from cdc_flight.core.ops.releases import (
    FIRST_COPY_INTENT,
    IDENTITY_DEFAULT,
    LOG_READERS,
    QUEUE,
    RELEASE_STAMPED,
    SCHEMA_FOLLOW,
    SOFT_DELETES,
    STAMP,
    record_deployed,
)

SCENARIOS = sorted(FIXED)[:6]


def same_across_formats(tmp_path, layout, script, **options):
    two, _ = run_pair(tmp_path / "f2", layout, script, protocol=2, **options)
    three, stats = run_pair(tmp_path / "f3", layout, script, protocol=3, **options)
    assert two[0] == two[1] and three[0] == three[1]  # each format: both folds agree
    assert three == two, json.dumps(stats)  # and the formats agree
    return three


@pytest.mark.parametrize("name", SCENARIOS)
def test_a_format3_store_applies_exactly_as_format_2(tmp_path, name):
    layout, script = FIXED[name]
    same_across_formats(tmp_path, layout, script, max_commits=2, max_batch_events=100_000)


@pytest.mark.parametrize("seed", range(6))
def test_seeded_streams_apply_the_same_in_both_formats(tmp_path, seed):
    rng = random.Random(seed)
    layout, script = random_script(rng)
    same_across_formats(
        tmp_path,
        layout,
        script,
        max_commits=rng.choice([1, 2, 3]),
        max_batch_events=rng.choice([2, 100_000]),
    )


def _rows(side):
    m = side.apply.mirror
    return side.con.execute(
        f"SELECT * EXCLUDE (_cdc_updated_at) FROM {m}.public.items ORDER BY ALL"
    ).fetchall()


@pytest.mark.parametrize("fold", ["sql", "python"])
def test_a_format2_day_takes_format3_rows_and_pages_union_by_name(tmp_path, fold):
    """Day 0 holds only format-2 frames; day 1 format-2 frames, then (after the cut,
    simulated) format-3 ones; day 2 format-3 frames. One page spanning the three days, one of
    them without `exclusion_hash`, reads them all."""
    layout = dict(
        identity="f", keys=("id",), columns=((1, "id", 25, -1), (0, "a", 25, -1), (0, "b", 25, -1))
    )
    side = Side(tmp_path, "mix", fold, layout, max_commits=1, apply_options={}, protocol=2)
    try:
        lsn = 100

        def commit(cells, day):
            nonlocal lsn
            items = [
                i
                for wire in (
                    pgstream.begin(lsn, lsn, 7),
                    pgstream.insert(OID, cells),
                    pgstream.commit(lsn, lsn + 5, lsn),
                )
                for i in side.spool.feed(wire)
            ]
            side.log.acquire("writer")
            try:
                side.log.append(items, partition_day=day)
                checkpoint = side.log.checkpoint()
                side.log.record_keys(dict(side.catalog_keys), checkpoint, checkpoint)
            finally:
                side.log.release()
            lsn += 10

        commit(("0", "a0", "b0"), "20261105")  # a day that stays format 2
        commit(("1", "a1", "b1"), "20261106")
        # The cut, in place (simulated here; the cutover change makes it): at a unit end the
        # store and the writer move to format 3 with a new unit configuration revision.
        config = cut_to_format3(side.log, max_commits=1, chunk_frames=3)
        three, units = config.text_binding, config.unit_config
        side.spool = Spool(
            config,
            {OID: ("id",), 102: ("id",), 900: ("id",)},
            900,
            "marker",
            binding=three,
            start_lsn=side.log.checkpoint(),
            unit_config=units,
            clock=lambda: 0,
            protocol=3,
        )
        side.spool.feed(pgstream.relation(OID, "public", "items", "f", layout["columns"]))
        commit(("2", "a2", "b2"), "20261106")  # the format-2 day gains exclusion_hash
        commit(("3", "a3", "b3"), "20261107")  # a format-3 day
        columns = {
            day: [
                c
                for (c,) in side.con.execute(
                    "SELECT column_name FROM duckdb_columns() WHERE schema_name=? AND table_name=?",
                    [side.log_config.source_id, f"frames_v2_{day}"],
                ).fetchall()
            ]
            for day in ("20261105", "20261106", "20261107")
        }
        assert "exclusion_hash" not in columns["20261105"], columns
        assert all("exclusion_hash" in columns[d] for d in ("20261106", "20261107")), columns
        results = [(r.status, r.events) for r in side.apply.run(tables=(TABLE,), run_id="mixed")]
        assert results == [("caught_up", 4)], results
        assert [r[:3] for r in _rows(side)] == [
            ("0", "a0", "b0"),
            ("1", "a1", "b1"),
            ("2", "a2", "b2"),
            ("3", "a3", "b3"),
        ]
    finally:
        side.con.close()


def cut_to_format3(log, **unit):
    """What the cutover records, in one transaction: a format-3 unit configuration revision,
    protocol_v2 at format 3 with its binding, and the registered identity at format 3.
    Returns (and installs) the writer's new configuration."""
    three = binding3()
    revision = log.config.unit_config.revision + 1
    units = f3.UnitConfig(revision=revision, **unit)
    payload = encoded(asdict(units))
    with log.transaction():
        log.execute(
            "INSERT INTO {s}unit_configs_v2 (revision,binding_hash,config_json) VALUES (?,?,?)",
            [revision, three.digest.hex(), payload],
        )
        log.execute(
            "UPDATE {s}protocol_v2 SET format_version=3,min_reader=3,binding_hash=?,"
            "binding_json=?,active_revision=? WHERE id=1",
            [three.digest.hex(), encoded(asdict(three)), revision],
        )
        identity = json.loads(log.execute("SELECT binding FROM {s}source WHERE id=1").fetchone()[0])
        identity["format_version"] = 3
        log.execute(
            "UPDATE {s}source SET binding=? WHERE id=1", [json.dumps(identity, sort_keys=True)]
        )
    log.config = replace(log.config, text_binding=three, unit_config=units)
    return log.config


def test_a_format3_store_reads_back_as_format_3(tmp_path):
    side = Side(
        tmp_path, "rb", "sql", FIXED[SCENARIOS[0]][0], max_commits=2, apply_options={}, protocol=3
    )
    try:
        from cdc_flight.core.runtime.runtime import open_log

        log = open_log(side.con, side.log_config)
        assert isinstance(log.config.text_binding, f3.Binding)
        assert isinstance(log.config.unit_config, f3.UnitConfig)
        assert log.config.format_version == 3
        position = log.unit_position()
        assert position["format_version"] == 3
        head = side.apply.reader.head()
        assert head.epoch == 1
        recovery = log.recovery()
        assert isinstance(recovery.binding, f3.Binding)
    finally:
        side.con.close()


def test_a_durable_open_format3_prefix_replays(tmp_path):
    """A unit left open (two commits of a max_commits=3 unit) recovers as format 3's."""
    layout = FIXED[SCENARIOS[0]][0]
    side = Side(tmp_path, "op", "sql", layout, max_commits=3, apply_options={}, protocol=3)
    try:
        lsn = 100
        for i in range(2):
            items = [
                x
                for wire in (
                    pgstream.begin(lsn, lsn, 7),
                    pgstream.insert(OID, tuple(str(i) for _ in layout["columns"])),
                    pgstream.commit(lsn, lsn + 5, lsn),
                )
                for x in side.spool.feed(wire)
            ]
            side.log.acquire("writer")
            try:
                side.log.append(items, partition_day="20261106")
            finally:
                side.log.release()
            lsn += 10
        side.log.acquire("writer")
        try:
            recovery = side.log.recovery()
        finally:
            side.log.release()
        assert recovery.open_anchor is not None and recovery.prefix
        assert all(isinstance(d, f3.Descriptor) for c in recovery.prefix for d in c.descriptors)
        replay = Spool(
            side.log_config,
            {OID: ("id",), 102: ("id",), 900: ("id",)},
            900,
            "marker",
            binding=recovery.binding,
            start_lsn=recovery.confirmed_end,
            unit_config=recovery.unit_config,
            replay=recovery.prefix,
            clock=lambda: 0,
            protocol=3,
        )
        replay.feed(
            pgstream.relation(OID, "public", "items", layout["identity"], layout["columns"])
        )
        lsn = 100
        for i in range(2):  # the same wire again: byte-identical, no error
            for wire in (
                pgstream.begin(lsn, lsn, 7),
                pgstream.insert(OID, tuple(str(i) for _ in layout["columns"])),
                pgstream.commit(lsn, lsn + 5, lsn),
            ):
                replay.feed(wire)
            lsn += 10
    finally:
        side.con.close()


def _chunk(exclusions=None):
    s = Spool(
        side_config(),
        {101: ("id",)},
        900,
        "m",
        binding=binding3(),
        start_lsn=90,
        unit_config=f3.UnitConfig(max_commits=1),
        clock=lambda: 0,
        protocol=3,
        exclusions=exclusions or {},
    )
    rel = pgstream.relation(101, "public", "items", "f", ((1, "id", 25, -1), (0, "v", 25, -1)))
    out = []
    for wire in (
        rel,
        pgstream.begin(100, -5, 7),
        pgstream.insert(101, ("1", "x")),
        pgstream.commit(100, 101, -4),
    ):
        out.extend(s.feed(wire))
    return next(c for c in out if hasattr(c, "table"))


def side_config():
    from test_format2_protocol import config

    return config()


def test_the_store_checks_an_exclusion_set_against_its_hash():
    _validate_chunk_rows(_chunk())  # no exclusions
    chunk = _chunk({101: ("v",)})
    _validate_chunk_rows(chunk)  # a consistent exclusion set
    (desc,) = chunk.descriptors
    wrong = replace(desc, exclusion_hash=f3.exclusion_hash(("other",)))
    with pytest.raises(ValueError, match="exclusion hash"):
        _validate_chunk_rows(replace(chunk, descriptors=(wrong,)))


def test_a_format3_chunk_needs_format3_descriptors():
    from cdc_flight.core.log import format2 as f2

    chunk = _chunk()
    plain = tuple(
        f2.Descriptor(*[getattr(d, f) for f in f2.Descriptor.__dataclass_fields__])
        for d in chunk.descriptors
    )
    with pytest.raises(ValueError, match="format-3 descriptors"):
        _validate_chunk_rows(replace(chunk, descriptors=plain))


def test_every_log_reader_records_the_format3_level():
    assert set(RELEASE_STAMPED) < set(LOG_READERS)
    assert set(LOG_READERS) - set(RELEASE_STAMPED) == {
        "ingest",
        "compact",
        "epoch",
        "delete-source",
    }
    assert (
        set(STAMP) == set(LOG_READERS)
        and set(STAMP.values()) == {FIRST_COPY_INTENT}
        and QUEUE > SCHEMA_FOLLOW > SOFT_DELETES > IDENTITY_DEFAULT > EXCLUSION > FORMAT3
    )
    written = []
    for command in LOG_READERS + ("preflight",):
        record_deployed(
            lambda sql, params: written.append(params[0]),
            command,
            "f",
            STAMP[command] if command in STAMP else 0,
        )
    assert written == list(LOG_READERS)  # preflight never opens the log


# Each command that opens the log records its own level -------------------------------

# The module whose run records each LOG_READERS command's level (a Flight left out of a
# deploy, or rolled back, is only seen through its own run). table-action and quarantine
# share action_flight's runner, which records the command it runs.
RECORDED_IN = {
    "ingest": "cli",
    "apply": "cli",
    "backfill": "core.backfill.step",
    "compact": "core.log.compact",
    "epoch": "epoch_flight",
    "delete-source": "delete_source_flight",
    "table-membership": "membership_flight",
}
SHARED_RUNNER = ("core.actions.action_flight", ("table-action", "quarantine"))


def _record_release_calls():
    import ast

    found = {}
    for path in src_files():
        for node in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", None) == "record_release"
                and len(node.args) >= 2
            ):
                arg = node.args[1]
                key = arg.value if isinstance(arg, ast.Constant) else f"<{ast.unparse(arg)}>"
                found.setdefault(key, set()).add(dotted(path))
    return found


def test_every_log_reader_records_its_level_from_its_own_run():
    calls = _record_release_calls()
    module, shared = SHARED_RUNNER
    assert set(RECORDED_IN) | set(shared) == set(LOG_READERS)
    for command, where in RECORDED_IN.items():
        assert where in calls.get(command, set()), (command, calls)
    assert module in calls.get("<command>", set()), calls  # action_flight's runner
    from cdc_flight.core.actions import quarantine_flight

    # quarantine runs action_flight's runner with its own command (a call, not a mention).
    assert 'action_flight.main(owner, environ, QUARANTINE, fault=fault, command="quarantine")' in (
        _source(quarantine_flight)
    )


def _source(module):
    from pathlib import Path

    return Path(module.__file__).read_text()
