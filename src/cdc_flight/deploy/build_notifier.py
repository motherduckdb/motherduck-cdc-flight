"""Build the notifier Flight's source (docs/alerting.md): one self-contained file that
installs nothing from this repository. Its only dependency is a pinned duckdb.

    python scripts/build_notifier.py <output>

The file embeds the source of the modules the notifier runs (MODULES, verbatim) and loads
each as `cdc_flight.<name>` before running cdc_flight.notifier.main(), so the code it runs
is exactly the repository's. A PyPI outage still stops it (duckdb is installed from PyPI on
each run); the external heartbeat monitor covers that.
"""

import argparse
import hashlib
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]  # the checkout
SRC = ROOT / "src" / "cdc_flight"
# In load order: each imports only those before it.
MODULES = ("ops_schema", "alert_rules", "alert_view", "notifier")
LIMIT = 200_000  # MotherDuck's Flight source limit

LOADER = """
import sys as _sys
import types as _types


def _load():
    package = _types.ModuleType("cdc_flight")
    package.__path__ = []
    _sys.modules["cdc_flight"] = package
    for name, source in _MODULES:
        module = _types.ModuleType("cdc_flight." + name)
        _sys.modules[module.__name__] = module
        setattr(package, name, module)
        exec(compile(source, "cdc_flight/" + name + ".py", "exec"), module.__dict__)
    return _sys.modules["cdc_flight.notifier"]


if __name__ == "__main__":
    _sys.exit(_load().main())
"""


def duckdb_pin():
    """The duckdb version the package pins (pyproject.toml): MotherDuck's supported one."""
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["dependencies"]
    [pin] = [d for d in deps if d.startswith("duckdb==")]
    return pin


def requirements():
    return duckdb_pin() + "\n"


def _modules():
    return [(name, (SRC / f"{name}.py").read_text()) for name in MODULES]


def digest():
    """A short digest of the embedded modules: which build a deployed notifier runs."""
    return hashlib.sha256("".join(s for _, s in _modules()).encode()).hexdigest()[:16]


def source():
    """The notifier Flight's source_code."""
    modules = _modules()
    digest_ = digest()
    body = ",\n".join(f"    ({name!r}, {text!r})" for name, text in modules)
    text = (
        '"""The cdc-flight notifier (docs/alerting.md), built by scripts/build_notifier.py.\n'
        f"Modules: {', '.join(MODULES)}; source digest {digest_}. Do not edit: rebuild."
        '"""\n\n'
        f"_MODULES = (\n{body},\n)\n" + LOADER
    )
    if len(text.encode()) > LIMIT:
        raise SystemExit(f"the notifier source is {len(text.encode())} bytes, over {LIMIT}")
    return text


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("output", type=Path)
    args = parser.parse_args(argv)
    args.output.write_text(source())
    print(
        f"wrote {args.output} ({len(source().encode())} bytes); requirements: {requirements().strip()}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
