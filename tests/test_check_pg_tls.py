"""scripts/check_pg_tls.py never prints the DSN, even when the DSN is malformed."""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/check_pg_tls.py"
SECRET = "pw-fragment-7f3a"


def check(env_value):
    env = {"PATH": "/usr/bin:/bin", "CDC_PG_DSN_TEST": env_value}
    return subprocess.run(
        [sys.executable, str(SCRIPT), "CDC_PG_DSN_TEST"],
        env=env, capture_output=True, text=True, timeout=60, cwd=ROOT,
    )  # fmt: skip


@pytest.mark.parametrize(
    "dsn",
    [
        f"host=db.example.com user=cdc password=abc {SECRET}",  # unquoted space
        f"host=db.example.com password='{SECRET}",  # unterminated quote
    ],
)
def test_a_malformed_dsn_is_refused_without_its_value(dsn):
    done = check(dsn)
    assert done.returncode != 0
    out = done.stdout + done.stderr
    assert SECRET not in out and "abc" not in out
    assert "is not a valid DSN (its value is never shown)" in out


def test_an_unexpected_error_shows_only_its_type():
    sys.path.insert(0, str(ROOT / "scripts"))
    import check_pg_tls

    def boom():
        raise RuntimeError(f"connection to {SECRET} failed")

    with pytest.raises(SystemExit) as stopped:
        check_pg_tls.guarded(boom)
    assert str(stopped.value) == "FAIL: RuntimeError (its message isn't shown)"
    with pytest.raises(SystemExit, match="^1$"):
        check_pg_tls.guarded(lambda: (_ for _ in ()).throw(SystemExit(1)))
