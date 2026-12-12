"""Write docs/setup.md's published "Setup" Flight stub for this release:

    uv run python scripts/setup_stub.py           # rewrite the block and its version
    uv run python scripts/setup_stub.py --check   # exit 1 if either is out of date

The version comes from pyproject.toml, the same source tests/test_docs.py checks against, so a
release's version bump and one run of this script update the stub and the prose together.
"""

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs" / "setup.md"
HEADING = '### The "Setup" Flight'


def release():
    return tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]


def render(text, version):
    """`text` with its Setup Flight block and "for this release (X.Y.Z)" set to `version`."""
    sys.path.insert(0, str(ROOT / "src"))
    from cdc_flight.deploy import build_flight

    stub = build_flight.stub("setup", version, version).rstrip("\n") + "\n"
    head, rest = text.split(HEADING, 1)
    section, tail = (rest.split("\n## ", 1) + [""])[:2]
    section, n = re.subn(
        r"```python\n.*?```", lambda m: f"```python\n{stub}```", section, flags=re.S
    )
    if n != 1:
        raise SystemExit(f"{DOC}: expected one python block under {HEADING}, found {n}")
    section, n = re.subn(r"for this release \([^)]*\)", f"for this release ({version})", section)
    if n != 1:
        raise SystemExit(
            f'{DOC}: expected one "for this release (X.Y.Z)" under {HEADING}, found {n}'
        )
    return head + HEADING + section + ("\n## " + tail if tail else "")


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    text = DOC.read_text()
    new = render(text, release())
    if "--check" in argv:
        return 0 if new == text else 1
    DOC.write_text(new)
    return 0


if __name__ == "__main__":
    sys.exit(main())
