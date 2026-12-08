"""Column exclusion end to end, the md_suite node (dev-docs/testing.md; docs/tables.md,
excluded columns): one source through every exclusion stage, on MotherDuck in md_suite
and locally otherwise.

1. A published mirror; at release level 6 the "Change excluded columns" action (its dry
   run, then the real run with the literal) excludes `v`.
2. A write with a sentinel in `v`: the sentinel is in no change-log table (frames, day
   tables, ledgers, history) and nowhere in the mirror database, and the mirror's `v`
   column is dropped.
3. The one-way door: the store's min_reader is 4, and an older reader refuses it.
4. A rename of `v` fails the strict check: the table holds with the approved text.
5. The action removes the exclusion: the resync waits for ingest, starts after the next
   ingest run, publishes, and the mirror has the column again (renamed `v_old`).
"""

from dataclasses import replace

import pytest
from test_backfill2_pg import populated2  # noqa: F401 (fixture)
from test_exclusion_ingest import SECRET, min_reader, mirror_hits, stamp, stored_anywhere

from cdc_flight.core.actions import membership
from cdc_flight.core.apply import exclusion as ex
from cdc_flight.core.apply.apply2 import Apply2
from cdc_flight.core.log.ingest import run_once
from cdc_flight.sources.postgres.adapter import PostgresAdapter


def publish(backfill, source, ingest, log, big, base):
    """Run the table's backfill to publication, ingesting between runs (the chain's
    re-triggers); writes use ids from `base`."""
    statuses = []
    for i in range(80):
        result = backfill.run_table(big, max_chunks=8)
        statuses.append(result.status)
        if result.status in ("published", "failed"):
            break
        source.execute("INSERT INTO big VALUES (%s, 'c', 'n')", [base + i])
        assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert result.status == "published", (result, statuses[-4:])
    return statuses


def mirror_columns(apply, oid):
    current = apply.state(oid)
    return [r[0] for r in apply.con.execute(f"DESCRIBE {current['target']}").fetchall()]


@pytest.mark.postgres
def test_column_exclusion_end_to_end(stores, populated2, monkeypatch):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    pg = source.con
    stamp(log, ex.EXCLUSION)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    oid = backfill.registered(big)[0]
    publish(backfill, source, ingest, log, big, 700000)
    apply = Apply2(stores[0].con, replace(backfill.config, tables=(big,)), retention=retention())
    assert "v" in mirror_columns(apply, oid)

    # 1. The "Change excluded columns" action: a dry run, then the real run.
    dry = membership.exclude_columns(
        log, backfill, pg, big, ("v",), dry_run=True, adapter=PostgresAdapter()
    )
    assert dry.status == "would" and dry.observed["resync"] is False, dry
    literal = dry.observed["confirm"]
    assert dry.next_steps == [f"type exactly: {literal}"]
    done = membership.exclude_columns(
        log, backfill, pg, big, ("v",), confirm=literal, adapter=PostgresAdapter()
    )
    assert done.status == "excluded", done

    # 2. A write with the sentinel: excluded at ingest, the mirror column dropped.
    source.execute("INSERT INTO big VALUES (900001, %s, 'n')", [SECRET])
    source.execute("UPDATE big SET v=%s WHERE id=1", [SECRET + "-u"])
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    [outcome] = apply.run()
    assert outcome.status == "caught_up", outcome
    assert "v" not in mirror_columns(apply, oid)
    assert stored_anywhere(log, SECRET) == 0
    assert mirror_hits(backfill, SECRET) == 0
    runs = apply.con.execute(
        f"SELECT detail FROM {apply.mirror}._cdc.runs WHERE status='column_excluded'"
    ).fetchall()
    assert runs and runs[0][0].endswith("removed from the mirror; its values are no longer kept")

    # 3. The one-way door: min_reader 4, and an older reader refuses the store.
    assert min_reader(log) == ex.EXCLUSION_READER
    from cdc_flight.core.log.ingest_common import SourceMismatch
    from cdc_flight.core.runtime import runtime

    with monkeypatch.context() as m:
        m.setattr(runtime, "READER", 3)  # 0.2.0's reader, before column exclusion
        with pytest.raises(SourceMismatch):
            runtime.open_log(log.con, log.config)

    # 4. A rename of the excluded column: every non-key column hidden, the table held.
    source.execute("ALTER TABLE big RENAME COLUMN v TO v_old")
    source.execute("INSERT INTO big VALUES (900002, %s, %s)", [SECRET + "-r", SECRET + "-n"])
    held = None
    for _ in range(4):
        assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
        [outcome] = apply.run()
        if outcome.status == "needs_resync":
            held = outcome
            break
        source.execute("INSERT INTO big VALUES (900003, 'x', 'y') ON CONFLICT DO NOTHING")
    assert held is not None and held.detail == ex.UNVERIFIED_DETAIL, held
    assert stored_anywhere(log, SECRET) == 0 and mirror_hits(backfill, SECRET) == 0

    # 5. The action removes the exclusion: the resync waits for ingest, then publishes
    # a mirror with the column.
    literal = ex.confirmation(big, ())
    dry = membership.exclude_columns(
        log, backfill, pg, big, (), dry_run=True, adapter=PostgresAdapter()
    )
    assert dry.status == "would" and dry.observed["resync"] is True, dry
    done = membership.exclude_columns(
        log, backfill, pg, big, (), confirm=literal, adapter=PostgresAdapter()
    )
    assert done.status == "excluded_resync", done
    waiting = backfill.run_table(big, max_chunks=1)
    assert (waiting.status, waiting.generation) == ("waiting_for_ingest", ""), waiting
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    publish(backfill, source, ingest, log, big, 800000)
    assert "v_old" in mirror_columns(apply, oid)
    [outcome] = apply.run()
    assert outcome.status == "caught_up", outcome
