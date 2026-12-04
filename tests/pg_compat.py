"""Require compatibility evidence when pytest is run with this plugin."""

import os

import pytest
from md_policy import remote

COMPAT_FAMILIES = {
    "postgres_recorder",
    "ingest_recorder_hard",
    "ingest_recorder_soft",
    "version_features",
    "slot_create",
    "source_binding",
    "ingest_epoch",
    "generation_catchup",
    "native_types",
    "trial_decode",
    "three_races",
    "recover_present",
}

PG13_SKIPS = {
    "tests/test_pg_matrix.py::test_schema_publication_is_rejected": "FOR TABLES IN SCHEMA does not exist before PostgreSQL 15",
    "tests/test_table_checks.py::test_a_publication_row_filter_on_one_table_holds_it[local]": "row filters need PostgreSQL 15",
    "tests/test_pg_matrix.py::test_publish_generated_columns_is_rejected": "publish_generated_columns does not exist before PostgreSQL 18",
}
PG18_SKIPS = {
    "tests/test_ingest_batching.py::test_empty_transactions_are_bounded_by_the_cap[local]": "PostgreSQL 15+ skips empty transactions in pgoutput",
}


class Gate:
    def __init__(self, families, expected_skips):
        self.families = families
        self.expected_skips = expected_skips
        self.collected = {}
        self.passed = set()
        self.unexpected_skips = set()

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, config, items):
        removed = [item for item in items if remote(item)]
        if removed:
            config.hook.pytest_deselected(items=removed)
            items[:] = [item for item in items if not remote(item)]

    def pytest_collectreport(self, report):
        if report.skipped:
            self.unexpected_skips.add(report.nodeid)

    def pytest_collection_finish(self, session):
        for item in session.items:
            marker = item.get_closest_marker("pg_compat")
            family = marker.args[0] if marker else ""
            if item.get_closest_marker("replica"):
                family = "replica"
            self.collected[item.nodeid] = family
        self.require_families(set(self.collected.values()), "collected")

    def require_families(self, actual, outcome):
        missing = self.families - actual
        unexpected = actual - self.families
        if missing or unexpected:
            raise pytest.UsageError(
                f"PostgreSQL compatibility families {outcome}: "
                f"missing {sorted(missing)}, unexpected {sorted(unexpected)}"
            )

    def pytest_runtest_logreport(self, report):
        if report.passed and report.when == "call":
            self.passed.add(self.collected[report.nodeid])
        if report.skipped:
            _, _, reason = report.longrepr
            if self.expected_skips.get(report.nodeid) != reason.removeprefix("Skipped: "):
                self.unexpected_skips.add(report.nodeid)

    def pytest_sessionfinish(self, session, exitstatus):
        if exitstatus != pytest.ExitCode.OK or session.config.option.collectonly:
            return
        missing = self.families - self.passed
        if missing or self.unexpected_skips:
            terminal = session.config.pluginmanager.get_plugin("terminalreporter")
            terminal.write_line(f"Compatibility families without a pass: {sorted(missing)}")
            terminal.write_line(f"Unexpected compatibility skips: {sorted(self.unexpected_skips)}")
            session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_addoption(parser):
    parser.addoption("--pg-compat-profile", choices=("compatibility", "replica"))


def pytest_configure(config):
    profile = config.getoption("pg_compat_profile")
    if profile == "compatibility":
        expected = {"13": PG13_SKIPS, "18": PG18_SKIPS}
        major = os.getenv("CDC_TEST_PG_MAJOR")
        if major not in expected:
            raise pytest.UsageError("the compatibility profile requires CDC_TEST_PG_MAJOR=13 or 18")
        config.pluginmanager.register(Gate(COMPAT_FAMILIES, expected[major]))
    elif profile == "replica":
        config.pluginmanager.register(Gate({"replica"}, {}))
