"""Test support: every module under src/cdc_flight, for tests that scan the source.

A flat `SRC.glob("*.py")` misses the subpackages (core/, sources/, deploy/), so a test that
scans the source would silently stop seeing code moved into them (R5f of the 0.4.0 refactor).
Scan with `src_files()`, and key by `dotted()` (module-like) or `rel()` (file-like): flat
modules keep their old keys ("ingest", "ingest.py"), subpackage modules get dotted or
relative ones ("sources.postgres.session", "sources/postgres/session.py").
"""

from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src" / "cdc_flight"


def is_shim(path):
    """An R6 alias shim: a module left at a pre-0.4.0 path that replaces itself in
    sys.modules with the moved module. It holds no code of its own to scan."""
    text = path.read_text()
    return "sys.modules[__name__] = _m" in text and text.count("\n") < 12


def src_files(root=SRC, *, shims=False):
    """Every .py file under `root`, recursively, sorted; never __pycache__, and no alias
    shim unless `shims` (a test scanning the source would otherwise read a shim's one
    line and pass vacuously on a negative check)."""
    return sorted(
        p for p in root.rglob("*.py") if "__pycache__" not in p.parts and (shims or not is_shim(p))
    )


def dotted(path, root=SRC):
    """'ingest', 'core.adapter', 'sources.postgres' (a package's __init__)."""
    return ".".join(path.relative_to(root).with_suffix("").parts).removesuffix(".__init__")


def rel(path, root=SRC):
    """'ingest.py', 'sources/postgres/session.py'."""
    return path.relative_to(root).as_posix()
