"""`cdc-flight-doctor --source`'s version 1 output and exit codes, byte for byte, through the
installed command's entry point (pyproject's console script). The golden was recorded before
`--installation` was added and the entry point moved."""

import importlib
import json
import tomllib
from pathlib import Path

import pytest
from test_doctor import INGEST_ID, _clock, db, healthy  # noqa: F401 (fixtures)

from cdc_flight.core.ops import doctor_cli

GOLDEN = Path(__file__).parent / "fixtures" / "doctor-source-v1.json"
ROOT = Path(__file__).parent.parent


def command():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    module, function = project["scripts"]["cdc-flight-doctor"].split(":")
    return getattr(importlib.import_module(module), function)


def case(name, db):  # noqa: F811
    if name == "unknown_source":
        healthy(db)
        return "other"
    healthy(db, beat=name == "healthy")
    if name == "problems":
        db.con.execute("DELETE FROM fake_flights WHERE id = ?", [INGEST_ID])
        db.con.execute("UPDATE cdc_ops.main.apply_status SET state = 'needs_action'")
    return "s"


@pytest.mark.parametrize("name", ["healthy", "problems", "unknown_source"])
def test_source_output_is_unchanged(name, db, monkeypatch, capsys):  # noqa: F811
    source = case(name, db)

    class Kept:
        def execute(self, sql, params=()):
            return db.con.execute(sql, params)

        def close(self):
            pass

    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x" * 20)
    monkeypatch.delenv("CDC_MIRROR_DATABASE", raising=False)
    monkeypatch.setattr(doctor_cli, "connect", lambda *names: Kept())
    got = {}
    for form, flags in (("text", []), ("json", ["--json"])):
        with pytest.raises(SystemExit) as done:
            command()(["--source", source, *flags])
        got[form] = dict(exit=done.value.code, stdout=capsys.readouterr().out)
    assert got == json.loads(GOLDEN.read_text())[name]
