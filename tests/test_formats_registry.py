"""The change-log format registry (core/log/formats.py): one (kind, version) → module table that
every format dispatch resolves through. For PostgreSQL every site resolves exactly the class it
chose before the registry, on every store shape; a mysql-1 store can never take PostgreSQL's
format-3 cutover."""

from types import SimpleNamespace

import pytest

from cdc_flight.core.errors import SourceMismatch
from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import format3 as f3
from cdc_flight.core.log import formats, mysql1
from cdc_flight.core.log.ingest_log2 import IngestLog2

# Every cell mapping revision a stored row could carry, including malformed ones.
REVISIONS = [1, 2, 3, 0, None, "2"]


def test_the_registry():
    assert formats.FORMATS == {("postgres", 2): f2, ("postgres", 3): f3, ("mysql", 1): mysql1}
    assert set(formats.ITEMS) == set(formats.FORMATS)
    assert formats.ITEMS[("mysql", 1)] == "neutral"
    assert formats.kinds() == ("postgres", "mysql")
    assert formats.versions("postgres") == f3.READABLE
    assert formats.versions("mysql") == (1,)
    for (kind, version), module in formats.FORMATS.items():
        assert formats.module(kind, version) is module
        assert module.FORMAT_VERSION == version
        assert formats.by_mapping(kind, module.CELL_MAPPING_REVISION) is module


@pytest.mark.parametrize("pair", [("postgres", 1), ("postgres", 4), ("mysql", 2), ("oracle", 1)])
def test_an_unknown_pair_is_refused_with_the_openers_text(pair):
    with pytest.raises(SourceMismatch, match="unsupported source protocol"):
        formats.module(*pair)


# Each site's expression before the registry, for PostgreSQL.
BEFORE = {
    "unit_config": lambda rev: f3.UnitConfig if rev == 2 else f2.UnitConfig,
    "descriptor": lambda rev: f3.Descriptor if rev == f3.CELL_MAPPING_REVISION else f2.Descriptor,
    "binding": lambda rev: {1: f2.Binding, 2: f3.Binding}.get(rev, f2.Binding),
    "format_version": lambda rev: 3 if rev == 2 else 2,
    "chunk": lambda rev: (
        (f3.FRAME_SCHEMA, f3.EVENT_HEADER.size)
        if rev == f3.CELL_MAPPING_REVISION
        else (f2.FRAME_SCHEMA, f2.EVENT_HEADER.size)
    ),
}
AFTER = {
    "unit_config": lambda m: m.UnitConfig,
    "descriptor": lambda m: m.Descriptor,
    "binding": lambda m: m.Binding,
    "format_version": lambda m: m.FORMAT_VERSION,
    "chunk": lambda m: (m.FRAME_SCHEMA, m.EVENT_HEADER.size),
}


@pytest.mark.parametrize("site", sorted(BEFORE))
@pytest.mark.parametrize("revision", REVISIONS)
def test_every_postgres_site_resolves_what_it_did_before(site, revision):
    assert AFTER[site](formats.by_mapping("postgres", revision)) == BEFORE[site](revision)


@pytest.mark.parametrize("revision", [2, 3, 0, None])
def test_a_mysql_revision_outside_its_line_is_refused(revision):
    with pytest.raises(ValueError):
        formats.by_mapping("mysql", revision)


SETTINGS = (
    ("binlog_format", "ROW"),
    ("binlog_row_image", "FULL"),
    ("binlog_row_metadata", "FULL"),
    ("binlog_row_value_options", ""),
    ("binlog_transaction_compression", "OFF"),
    ("character_set_server", "utf8mb4"),
    ("enforce_gtid_consistency", "ON"),
    ("gtid_mode", "ON"),
    ("lower_case_table_names", "0"),
    ("time_zone", "+00:00"),
    ("zero_date_policy", "hold"),
)


def test_a_mysql_store_never_takes_the_format3_cutover():
    """Its binding's mapping revision is 1, which alone would read as PostgreSQL's format 2: the
    cutover refuses on the binding's kind before reading or writing anything."""
    log = SimpleNamespace(
        config=SimpleNamespace(text_binding=mysql1.Binding("m", SETTINGS), format_version=2),
        _spool=None,
        transaction=lambda: pytest.fail("no transaction"),
        execute=lambda *a: pytest.fail("no statement"),
    )
    with pytest.raises(SourceMismatch, match="format-3 cutover is PostgreSQL's"):
        IngestLog2.cut_to_format3(log)


def test_a_postgres_format3_store_still_skips_the_cutover():
    binding = f3.Binding(
        "p",
        tuple((k, "x") for k in f2.OUTPUT_SETTINGS if "encoding" not in k)
        + (("server_encoding", "UTF8"), ("client_encoding", "UTF8")),
    )
    log = SimpleNamespace(config=SimpleNamespace(text_binding=binding, format_version=3))
    assert IngestLog2.cut_to_format3(log) is None


# Sites that still choose the format as PostgreSQL's whatever the store's kind. Safe while every
# opener refuses a non-PostgreSQL store (core/kinds.py). The change that lets a MySQL store exist must thread the store's kind into each and empty this list: MySQL's cell mapping
# revision 1 is PostgreSQL format 2's number.
POSTGRES_ONLY_SITES = {
    "src/cdc_flight/core/log/ingest_log2.py": 4,  # the exact and fast chunk validators each resolve one
    "src/cdc_flight/core/log/unit_store.py": 2,
}


def test_the_sites_that_assume_postgres_are_listed():
    import re
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    found = {}
    for path in sorted((root / "src").rglob("*.py")):
        n = len(re.findall(r"by_mapping\(\s*formats\.POSTGRES", path.read_text()))
        if n:
            found[path.relative_to(root).as_posix()] = n
    assert found == POSTGRES_ONLY_SITES
