"""Test support: every module under src/cdc_flight, for tests that scan the source.

A flat `SRC.glob("*.py")` misses the subpackages (core/, sources/, deploy/), so a test that
scans the source would silently stop seeing code moved into them (R5f of the 0.4.0 refactor).
Scan with `src_files()`, and key by `dotted()` (module-like) or `rel()` (file-like): flat
modules keep their old keys ("ingest", "ingest.py"), subpackage modules get dotted or
relative ones ("sources.postgres.session", "sources/postgres/session.py").
"""

from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src" / "cdc_flight"


def src_files(root=SRC):
    """Every .py file under `root`, recursively, sorted; never __pycache__."""
    return sorted(p for p in root.rglob("*.py") if "__pycache__" not in p.parts)


def dotted(path, root=SRC):
    """'ingest', 'core.adapter', 'sources.postgres' (a package's __init__)."""
    return ".".join(path.relative_to(root).with_suffix("").parts).removesuffix(".__init__")


def rel(path, root=SRC):
    """'ingest.py', 'sources/postgres/session.py'."""
    return path.relative_to(root).as_posix()
