"""A run's CPU timing lines (core/runtime/cpu.py; dev-docs/performance.md): ingest, apply and backfill
print `@flight-log timing connect` and `@flight-log timing run`, the run line before the run logs are
flushed so it's captured with them. Log-only: never a failure."""

import json
from types import SimpleNamespace

import duckdb
import pytest
from test_apply2 import LocalMD

from cdc_flight.core.errors import SourceMismatch
from cdc_flight.core.runtime import cpu


def test_the_run_line_has_the_quota_the_cpus_and_this_runs_deltas(monkeypatch, capsys):
    counters = iter(
        [
            dict(cpu_s=1.0, nr_throttled=3, throttled_usec=100),
            dict(cpu_s=1.5, nr_throttled=5, throttled_usec=400),
        ]
    )
    monkeypatch.setattr(cpu, "cpu_counters", lambda: next(counters))
    monkeypatch.setattr(cpu, "cpu_quota", lambda: 0.5)
    clock = cpu.run_clock()
    cpu.run_timing(clock, tables=3)
    (line,) = capsys.readouterr().out.splitlines()
    assert line.startswith("@flight-log timing run wall=")
    fields = dict(f.split("=", 1) for f in line.split()[3:])
    assert fields["tables"] == "3" and fields["quota"] == "0.5000" and int(fields["cpus"]) >= 1
    assert (
        fields["cpu_s"] == "0.5000"
        and fields["nr_throttled"] == "2"
        and fields["throttled_usec"] == "300"
    )


def test_the_run_line_never_raises(capsys):
    cpu.run_timing(None)  # a broken clock: nothing printed, nothing raised
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("command", ["apply", "backfill"])
def test_apply_and_backfill_print_connect_and_run_lines_before_the_logs_flush(
    tmp_path, monkeypatch, capsys, command
):
    """A run that fails (here on a store from before format 2) still prints both, the run line
    before flush_logs captures the run's lines."""
    from cdc_flight import cli

    with duckdb.connect(str(tmp_path / "legacy_log.duckdb")) as store:
        store.execute("CREATE SCHEMA legacy; CREATE TABLE legacy.source (id INTEGER)")
    for name, value in dict(
        CDC_SOURCE_ID="legacy", CDC_TABLES='["public.items"]', CDC_DATABASE="legacy_log",
        CDC_MIRROR_DATABASE="legacy_mirror", CDC_OPS_DATABASE="legacy_ops",
        CDC_PG_DSN="host=127.0.0.1 port=1 dbname=unused", CDC_BACKFILL_START="1",
    ).items():  # fmt: skip
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(cli.duckdb, "connect", LocalMD(tmp_path))
    flushed = []
    monkeypatch.setattr(cli, "flush_logs", lambda *a, **k: flushed.append(capsys.readouterr().out))
    run = cli.apply_main if command == "apply" else cli.backfill_main
    with pytest.raises(SourceMismatch):
        run(SimpleNamespace(command=command, table="public.items", abandon=False))
    (before_flush,) = flushed
    timing = [line for line in before_flush.splitlines() if line.startswith("@flight-log timing ")]
    assert [line.split()[2] for line in timing] == ["connect", "run"], timing
    assert " threads=" in timing[0] and " cpus=" in timing[1]  # quota: left out when unlimited


@pytest.mark.parametrize("command", ["apply", "backfill"])
def test_unreadable_counters_change_no_runs_outcome(tmp_path, monkeypatch, capsys, command):
    """The timing lines never decide anything: with every counter read failing, apply on a store
    not set up still finishes idle (exit 0, its result line), and backfill still fails with its
    own error."""
    from cdc_flight import cli

    def broken():
        raise OSError("no cgroup")

    monkeypatch.setattr(cpu, "cpu_counters", broken)
    monkeypatch.setattr(cpu, "cpu_quota", broken)
    duckdb.connect(str(tmp_path / "fresh_log.duckdb")).close()  # a store preflight hasn't set up
    for name, value in dict(
        CDC_SOURCE_ID="fresh", CDC_TABLES='["public.items"]', CDC_DATABASE="fresh_log",
        CDC_MIRROR_DATABASE="fresh_mirror", CDC_OPS_DATABASE="fresh_ops",
        CDC_PG_DSN="host=127.0.0.1 port=1 dbname=unused", CDC_BACKFILL_START="1",
    ).items():  # fmt: skip
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(cli.duckdb, "connect", LocalMD(tmp_path))
    monkeypatch.setattr(cli, "flush_logs", lambda *a, **k: None)
    args = SimpleNamespace(command=command, table="public.items", abandon=False)
    if command == "apply":
        cli.apply_main(args)  # returns: exit 0
        assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["status"] == "idle"
    else:
        with pytest.raises(SourceMismatch, match="isn't set up yet"):
            cli.backfill_main(args)
