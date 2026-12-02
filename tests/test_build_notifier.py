"""The notifier's single-file build: under the source limit, pinned to the package's duckdb,
and the built file itself runs a notifier pass against a local cdc_ops (in a subprocess,
where nothing of this package can be imported but what the file embeds)."""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from cdc_flight.deploy import build_notifier  # noqa: E402

DRIVER = r"""
import json, runpy, sys
built = runpy.run_path(sys.argv[1], run_name="built")
notifier = built["_load"]()
assert not hasattr(notifier, "__file__"), "imported the package, not the embedded source"
import duckdb
con = duckdb.connect()
con.execute(f"ATTACH '{sys.argv[2]}' AS cdc_ops")
notifier.ensure_schema(con, "cdc_ops")
con.execute("INSERT INTO cdc_ops.main.ingest_status (source_id, epoch, slots, slots_as_of) VALUES "
            "('s', 1, '[{\"is_current\": true, \"wal_status\": \"lost\"}]', epoch_us(current_timestamp))")
sent = []
class T:
    def send(self, channel, subject, body, payload): sent.append([channel, payload["event"], subject])
    def ping(self): pass
settings = notifier.Settings({"CDC_ALERT_ROUTES": "slack", "cdc_alerts_SLACK_WEBHOOK_URL": "https://x"})
result = notifier.run(con, settings, T(), None)
print(json.dumps(dict(result=result, sent=sent, modules=sorted(m for m in sys.modules if m.startswith("cdc_flight")))))
"""


def test_the_source_is_under_the_limit_and_embeds_every_module():
    text = build_notifier.source()
    assert len(text.encode()) < build_notifier.LIMIT
    for name in build_notifier.MODULES:  # verbatim: the repository's code, as a literal
        assert repr((ROOT / "src/cdc_flight" / f"{name}.py").read_text()) in text


def test_requirements_pin_the_packages_duckdb():
    """MotherDuck accepts only its supported duckdb; the package pins the same one."""
    import duckdb

    assert build_notifier.requirements() == f"duckdb=={duckdb.__version__}\n"


def test_the_embedded_modules_import_only_each_other_and_the_stdlib():
    """The file installs nothing else: every import is stdlib, duckdb, or an embedded module
    loaded before it."""
    import ast

    stdlib = set(sys.stdlib_module_names)
    for i, name in enumerate(build_notifier.MODULES):
        tree = ast.parse((ROOT / "src/cdc_flight" / f"{name}.py").read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] in stdlib | {"duckdb"}, (name, alias.name)
            elif isinstance(node, ast.ImportFrom):
                if node.module == "cdc_flight":
                    for alias in node.names:
                        assert alias.name in build_notifier.MODULES[:i], (name, alias.name)
                else:
                    assert node.module.split(".")[0] in stdlib | {"duckdb"}, (name, node.module)


def test_the_built_file_runs_a_notifier_pass(tmp_path):
    built = tmp_path / "notifier_flight.py"
    assert build_notifier.main([str(built)]) == 0
    driver = tmp_path / "driver.py"
    driver.write_text(DRIVER)
    out = subprocess.run(
        [sys.executable, "-I", str(driver), str(built), str(tmp_path / "ops.duckdb")],
        capture_output=True, text=True, cwd=tmp_path, timeout=120,
    )  # fmt: skip
    assert out.returncode == 0, out.stderr
    got = json.loads(out.stdout.strip().splitlines()[-1])
    assert got["result"]["status"] == "done" and got["result"]["opened"] == 1
    assert got["sent"][0][:2] == ["slack", "open"]
    assert got["modules"] == sorted(
        ["cdc_flight"] + [f"cdc_flight.{m}" for m in build_notifier.MODULES]
    )
