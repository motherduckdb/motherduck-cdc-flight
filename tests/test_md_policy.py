"""Selection is a fixed budget, including exact secondary-parameter IDs."""

import json
import os
import subprocess
import sys
from pathlib import Path

import md_policy
import pytest


@pytest.fixture
def policy_probe(pytester, monkeypatch):
    monkeypatch.delenv("MD_SUITE_EVENTS_DIR", raising=False)
    monkeypatch.delenv("MD_SUITE_RESULTS", raising=False)
    monkeypatch.delenv("MD_SUITE_RESOURCE_DIR", raising=False)
    monkeypatch.delenv("CDC_TEST_MD", raising=False)
    monkeypatch.delenv("CDC_TEST_PG_DSN", raising=False)
    source = Path(md_policy.__file__).read_text()
    pytester.makepyfile(md_policy_under_test=source)
    pytester.makeconftest(
        "from md_policy_under_test import *\ndef pytest_configure(config): configure(config)\ndef pytest_unconfigure(config): unconfigure(config)\n"
    )
    pytester.makepyfile(
        md_resources=Path(md_policy.__file__).with_name("md_resources.py").read_text()
    )
    rows = [
        {
            "nodeid": f"test_cases.py::test_case_{n}[motherduck]",
            "reason": "budget",
            "observed_seconds": n,
        }
        for n in range(md_policy.BUDGET)
    ]
    (pytester.path / "md_allowlist.json").write_text(json.dumps(rows))
    pytester.makepyfile(
        test_cases="""import pytest
@pytest.fixture
def stores(request):
    return request.param
"""
        + "\n".join(f"def test_case_{n}(stores): pass" for n in range(md_policy.BUDGET + 2))
    )
    return pytester


def test_fixed_budget_and_new_cases_default_to_local(policy_probe):
    result = policy_probe.runpytest_subprocess("-q")
    result.assert_outcomes(passed=2 * md_policy.BUDGET + 2)  # every local, exactly BUDGET remote


def test_old_environment_flags_cannot_restore_the_matrix(policy_probe, monkeypatch):
    monkeypatch.setenv("CDC_TEST_MD_FULL", "1")
    monkeypatch.setenv("CDC_TEST_MD_GATE", "1")
    result = policy_probe.runpytest_subprocess("-q")
    result.assert_outcomes(passed=2 * md_policy.BUDGET + 2)


def test_one_explicit_remote_diagnostic_is_available(policy_probe):
    result = policy_probe.runpytest_subprocess(
        "-q", f"test_cases.py::test_case_{md_policy.BUDGET}[motherduck]"
    )
    result.assert_outcomes(passed=1)


def test_removing_an_allowlist_entry_fails_collection(policy_probe):
    path = policy_probe.path / "md_allowlist.json"
    path.write_text(json.dumps(json.loads(path.read_text())[:-1]))
    result = policy_probe.runpytest_subprocess("--collect-only", "-q")
    assert result.ret != 0
    assert f"exactly {md_policy.BUDGET}" in result.stdout.str() + result.stderr.str()


def test_renaming_a_mandatory_test_fails_strict_collection(policy_probe, monkeypatch):
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")
    path = policy_probe.path / "test_cases.py"
    path.write_text(path.read_text().replace("test_case_19(", "test_renamed("))
    result = policy_probe.runpytest_subprocess("--collect-only", "--md-suite", "-q")
    assert result.ret != 0
    assert "missing=" in result.stdout.str() + result.stderr.str()


def test_a_skipped_mandatory_remote_case_is_not_green(policy_probe, monkeypatch):
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")
    path = policy_probe.path / "test_cases.py"
    path.write_text(
        path.read_text().replace(
            "def test_case_19(stores): pass",
            'def test_case_19(stores): pytest.skip("not completed")',
        )
    )
    result = policy_probe.runpytest_subprocess("--md-suite", "-q", "-n", "2")
    assert result.ret != 0
    assert "mandatory remote cases did not pass" in result.stdout.str()


def test_real_collection_partitions_into_the_two_md_suite_phases():
    """One real collection, as md_suite.py's local phase runs it (MotherDuck off). Every remote
    case is deselected, the allowlist among them (the remote phase runs exactly those ids),
    and the local phase keeps everything else. So the two phases cover everything a
    single-phase run executed, with no overlap."""
    root = Path(__file__).resolve().parents[1]
    script = """import json,pytest
class Check:
 deselected=[]
 def pytest_deselected(self,items): self.deselected.extend(items)
 def pytest_collection_finish(self,session):
  r=lambda i: getattr(getattr(i,'callspec',None),'params',{}).get('stores')=='motherduck' or i.get_closest_marker('motherduck') is not None
  print('PHASES='+json.dumps({'local':[i.nodeid for i in session.items],'local_remote':[i.nodeid for i in session.items if r(i)],'deselected':[i.nodeid for i in self.deselected],'deselected_local':[i.nodeid for i in self.deselected if not r(i)]}))
pytest.main(['--collect-only','-q','-p','no:cacheprovider','--md-suite-phase=local'],plugins=[Check()])
"""
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("CDC_TEST_MD", "PYTEST_", "MD_SUITE_"))
        and k.lower() != "motherduck_token"
    }
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=root,
        env=env,
        text=True,
        capture_output=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr
    phases = json.loads(
        next(
            line.split("=", 1)[1]
            for line in result.stdout.splitlines()
            if line.startswith("PHASES=")
        )
    )
    remote_ids = set(md_policy.allowlist())
    assert phases["local_remote"] == [] and phases["deselected_local"] == []
    # Deselected: the allowlist (the remote phase runs it) plus remote cases outside it, which
    # the budget removes in every run (the old single-phase shape never ran them either).
    deselected = set(phases["deselected"])
    assert remote_ids <= deselected and len(deselected) == len(phases["deselected"])
    local = set(phases["local"])
    assert len(local) == len(phases["local"]) and local.isdisjoint(remote_ids)
    assert len(local) > 3000  # the whole local tier, not an empty or partial collection


def test_an_allowlist_entry_requires_its_justification(policy_probe):
    path = policy_probe.path / "md_allowlist.json"
    rows = json.loads(path.read_text())
    rows[0]["reason"] = ""
    path.write_text(json.dumps(rows))
    result = policy_probe.runpytest_subprocess("--collect-only", "-q")
    assert result.ret != 0
    assert "justified" in result.stdout.str() + result.stderr.str()


def test_a_function_without_a_remote_param_does_not_widen_collection(policy_probe):
    result = policy_probe.runpytest_subprocess("-q", f"test_cases.py::test_case_{md_policy.BUDGET}")
    result.assert_outcomes(passed=1)


def test_unmarked_real_md_connections_are_refused_before_the_sdk(policy_probe, monkeypatch):
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")
    path = policy_probe.path / "test_cases.py"
    path.write_text(
        path.read_text() + '\ndef test_unmarked():\n import duckdb\n duckdb.connect("md:")\n'
    )
    result = policy_probe.runpytest_subprocess("--md-suite", "-q")
    assert result.ret != 0
    assert "unbudgeted MotherDuck connection" in result.stdout.str()


def test_only_the_controller_writes_failed_ids(policy_probe, monkeypatch):
    results = policy_probe.path / "results"
    monkeypatch.setenv("MD_SUITE_RESULTS", str(results))
    path = policy_probe.path / "test_cases.py"
    path.write_text(path.read_text() + "\ndef test_deliberate_failure(): assert False\n")
    result = policy_probe.runpytest_subprocess("-q", "-n", "2")
    assert result.ret != 0
    lines = results.read_text().splitlines()
    failures = [line for line in lines if line.startswith("FAILED ")]
    assert len(failures) == 1 and failures[0].startswith(
        "FAILED test_cases.py::test_deliberate_failure - "
    )
    assert len([line for line in lines if line.startswith("# start ")]) == 1
    assert len([line for line in lines if line.startswith("# end ")]) == 1


def test_the_local_phase_deselects_the_remote_budget(policy_probe):
    result = policy_probe.runpytest_subprocess("-q", "--md-suite-phase=local")
    result.assert_outcomes(passed=md_policy.BUDGET + 2, deselected=md_policy.BUDGET)


def test_the_local_phase_refuses_any_motherduck_connection(policy_probe):
    path = policy_probe.path / "test_cases.py"
    path.write_text(
        path.read_text() + '\ndef test_unmarked():\n import duckdb\n duckdb.connect("md:")\n'
    )
    result = policy_probe.runpytest_subprocess("-q", "--md-suite-phase=local")
    assert result.ret != 0
    assert "MotherDuck connection in md-suite's local phase" in result.stdout.str()


def remote_ids(probe):
    return [row["nodeid"] for row in json.loads((probe.path / "md_allowlist.json").read_text())]


def test_the_remote_phase_runs_exactly_the_budget(policy_probe, monkeypatch):
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")
    result = policy_probe.runpytest_subprocess(
        "-q", "--md-suite", "--md-suite-phase=remote", *remote_ids(policy_probe)
    )
    result.assert_outcomes(passed=md_policy.BUDGET)


def test_the_remote_phase_requires_the_md_suite_contract_and_no_local_cases(
    policy_probe, monkeypatch
):
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")
    ids = remote_ids(policy_probe)
    bare = policy_probe.runpytest_subprocess("-q", "--md-suite-phase=remote", *ids)
    assert bare.ret != 0 and "requires --md-suite" in bare.stdout.str() + bare.stderr.str()
    mixed = policy_probe.runpytest_subprocess(
        "-q", "--md-suite", "--md-suite-phase=remote", *ids, "test_cases.py::test_case_0[local]"
    )
    assert mixed.ret != 0
    assert "remote phase collected local cases" in mixed.stdout.str() + mixed.stderr.str()


def test_events_carry_the_suite_phase(policy_probe, monkeypatch):
    events = policy_probe.path / "events"
    events.mkdir()
    monkeypatch.setenv("MD_SUITE_EVENTS_DIR", str(events))
    monkeypatch.setenv("MD_SUITE_STARTED", "0")
    policy_probe.runpytest_subprocess("-q", "--md-suite-phase=local").assert_outcomes(
        passed=md_policy.BUDGET + 2, deselected=md_policy.BUDGET
    )
    rows = [json.loads(line) for f in events.glob("*.jsonl") for line in f.read_text().splitlines()]
    assert rows and {r["suite_phase"] for r in rows} == {"local"}
    assert {"configure", "collection_finish", "session_finish"} <= {r["phase"] for r in rows}


def md_on(monkeypatch):
    monkeypatch.setenv("CDC_TEST_MD", "1")
    monkeypatch.setenv("CDC_TEST_PG_DSN", "fake-unused-by-these-fixtures")


def test_a_whole_file_with_md_on_fails_listing_the_dropped_variants(policy_probe, monkeypatch):
    """CDC_TEST_MD=1 outside md_suite: a whole-file selection would run only the local variant
    of each non-allowlisted test, so collection fails and names them."""
    md_on(monkeypatch)
    for args in (["test_cases.py"], ["-n", "2", "test_cases.py"]):
        result = policy_probe.runpytest_subprocess("-q", *args)
        out = result.stdout.str() + result.stderr.str()
        assert result.ret == pytest.ExitCode.USAGE_ERROR, out
        assert "passed" not in result.parseoutcomes(), out  # nothing ran
        assert "leaves out 2 [motherduck] case(s)" in out
        for n in (md_policy.BUDGET, md_policy.BUDGET + 1):
            assert f"test_cases.py::test_case_{n}[motherduck...]" in out
        assert "test_case_0[" not in out.split("leaves out", 1)[1].split("Name one", 1)[0]


def test_several_named_nodes_with_md_on_fail_too(policy_probe, monkeypatch):
    md_on(monkeypatch)
    result = policy_probe.runpytest_subprocess(
        "-q", "test_cases.py::test_case_0", f"test_cases.py::test_case_{md_policy.BUDGET}"
    )
    out = result.stdout.str() + result.stderr.str()
    assert result.ret != 0 and "leaves out 1 [motherduck] case(s)" in out
    assert f"test_case_{md_policy.BUDGET}[motherduck...]" in out


def test_a_marked_remote_case_outside_the_allowlist_counts_as_dropped(policy_probe, monkeypatch):
    md_on(monkeypatch)
    path = policy_probe.path / "test_cases.py"
    path.write_text(path.read_text() + "\n@pytest.mark.motherduck\ndef test_marked(): pass\n")
    result = policy_probe.runpytest_subprocess(
        "-q", "-p", "no:warnings", "test_cases.py::test_marked", "test_cases.py::test_case_0"
    )
    out = result.stdout.str() + result.stderr.str()
    assert result.ret != 0 and "test_cases.py::test_marked\n" in out


def test_one_named_motherduck_node_with_md_on_runs_and_is_counted(policy_probe, monkeypatch):
    md_on(monkeypatch)
    result = policy_probe.runpytest_subprocess(
        "-q", f"test_cases.py::test_case_{md_policy.BUDGET}[motherduck]"
    )
    result.assert_outcomes(passed=1)
    assert "motherduck cases: 1 collected, 1 passed" in result.stdout.str()


def test_md_local_only_opts_out_and_the_count_says_so(policy_probe, monkeypatch):
    md_on(monkeypatch)
    for extra in ([], ["-n", "2"]):
        result = policy_probe.runpytest_subprocess("-q", "--md-local-only", *extra, "test_cases.py")
        result.assert_outcomes(passed=2 * md_policy.BUDGET + 2)
        line = f"motherduck cases: {md_policy.BUDGET} collected, {md_policy.BUDGET} passed"
        assert line in result.stdout.str()


def test_without_md_on_nothing_changes_and_no_count_is_printed(policy_probe):
    """A local run's remote cases would skip: no line that could be quoted as coverage."""
    for extra in ([], ["-n", "2"]):
        result = policy_probe.runpytest_subprocess("-q", *extra, "test_cases.py")
        result.assert_outcomes(passed=2 * md_policy.BUDGET + 2)
        assert "motherduck cases" not in result.stdout.str()


def test_md_suite_itself_is_unchanged(policy_probe, monkeypatch):
    """md_suite.py's phases own their selection: the remote phase names the budget, the local
    phase runs with CDC_TEST_MD unset. Neither is checked for dropped variants."""
    md_on(monkeypatch)
    result = policy_probe.runpytest_subprocess(
        "-q", "--md-suite", "--md-suite-phase=remote", *remote_ids(policy_probe)
    )
    result.assert_outcomes(passed=md_policy.BUDGET)
    line = f"motherduck cases: {md_policy.BUDGET} collected, {md_policy.BUDGET} passed"
    assert line in result.stdout.str()
    result = policy_probe.runpytest_subprocess("-q", "--md-suite", "-n", "2")
    result.assert_outcomes(passed=2 * md_policy.BUDGET + 2)
    monkeypatch.delenv("CDC_TEST_MD")
    result = policy_probe.runpytest_subprocess("-q", "--md-suite-phase=local")
    result.assert_outcomes(passed=md_policy.BUDGET + 2, deselected=md_policy.BUDGET)
    assert "motherduck cases" not in result.stdout.str()


@pytest.mark.parametrize("extra", [[], ["-n", "2"]])
@pytest.mark.parametrize(
    "deselect", [["-k", "local"], ["--deselect", "test_cases.py::test_case_0[motherduck]"]]
)
def test_k_or_deselect_dropping_an_allowlisted_variant_is_refused(policy_probe, monkeypatch,
                                                                  deselect, extra):  # fmt: skip
    """-k and --deselect deselect after md_policy's own pass: the refusal reads the final
    selection, so an allowlisted function's [motherduck] variant can't be dropped there."""
    md_on(monkeypatch)
    result = policy_probe.runpytest_subprocess(
        "-q", *extra, *deselect, "test_cases.py::test_case_0"
    )
    out = result.stdout.str() + result.stderr.str()
    assert result.ret == pytest.ExitCode.USAGE_ERROR, out
    assert "passed" not in result.parseoutcomes(), out  # nothing ran
    assert "test_cases.py::test_case_0[motherduck]" in out
    assert "collected, " not in out or "motherduck cases: 0 collected" in out


def test_k_that_keeps_both_variants_or_neither_is_fine(policy_probe, monkeypatch):
    md_on(monkeypatch)
    both = policy_probe.runpytest_subprocess("-q", "-k", "test_case_1", "test_cases.py")
    # test_case_1 and test_case_10..19: each allowlisted, both variants run
    both.assert_outcomes(passed=22)
    assert "motherduck cases: 11 collected, 11 passed" in both.stdout.str()
    neither = policy_probe.runpytest_subprocess(
        "-q",
        "-k",
        "test_case_0",
        "test_cases.py::test_case_0",
        f"test_cases.py::test_case_{md_policy.BUDGET}",
    )
    assert neither.ret == 0, neither.stdout.str()


def test_a_failing_remote_case_is_collected_but_not_passed(policy_probe, monkeypatch):
    md_on(monkeypatch)
    path = policy_probe.path / "test_cases.py"
    path.write_text(path.read_text().replace(
        "def test_case_3(stores): pass", "def test_case_3(stores): assert stores == 'local'"
    ))  # fmt: skip
    for extra in ([], ["-n", "2"]):
        result = policy_probe.runpytest_subprocess("-q", *extra, "test_cases.py::test_case_3")
        assert result.ret != 0
        assert "motherduck cases: 1 collected, 0 passed" in result.stdout.str()
