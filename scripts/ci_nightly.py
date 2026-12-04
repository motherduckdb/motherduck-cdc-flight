"""Select the marked workload on targeted PRs and verify the nightly report."""

import os
import subprocess
import sys
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree

TARGET_DIRECTORIES = (b".github/", b"scripts/perf/", b"src/", b"tests/")
TARGET_FILES = {
    b"scripts/ci_nightly.py",
    b"compose.yaml",
    b"pyproject.toml",
    b"scripts/md_suite.py",
    b"uv.lock",
}
EXPECTED_NODES = (
    "tests/test_gate_backfill.py::test_phase2_gate_backfill_every_table_under_seeded_workload[local]",
    "tests/test_gate_epoch.py::test_phase2_gate_resync_after_slot_loss_under_seeded_workload[local]",
    "tests/test_ingest_compaction_conflict.py::test_b2_a_drop_holding_past_every_retry_fails_the_run_until_the_lease_expires[local]",
    "tests/test_perf_harness.py::test_tiny_local_reps_through_the_f2_arm",
    "tests/test_perf_harness.py::test_the_deadline_stops_the_rep_cleanly_and_starts_no_other",
    "tests/test_perf_harness.py::test_a_rep_stuck_in_cleanup_is_killed_after_the_grace",
    "tests/test_perf_harness.py::test_a_rep_whose_parent_is_gone_stops_at_its_own_deadline",
    "tests/test_perf_harness.py::test_the_backstop_ends_a_rep_blocked_inside_a_postgres_call",
    "tests/test_perf_harness.py::test_a_rep_outliving_a_killed_run_stops_itself_after_the_deadline",
    "tests/test_phase2.py::test_phase2_gate_source_equals_mirror_under_seeded_workload[local]",
)
# Each version runs the same nightly tier today. Future version-specific skips
# must name the exact node and reason so infrastructure skips still fail.
EXPECTED_SKIPS = {}


def targets_nightly(path):
    return path in TARGET_FILES or path.startswith(TARGET_DIRECTORIES)


def targeted_pr(base, head):
    try:
        ancestor = subprocess.check_output(["git", "merge-base", base, head]).strip()
        changed = subprocess.check_output(
            ["git", "diff", "--no-renames", "--name-only", "-z", ancestor, head, "--"]
        )
        if changed and not changed.endswith(b"\0"):
            raise ValueError("unterminated path list")
        changed_paths = changed.split(b"\0")[:-1]
    except (OSError, subprocess.CalledProcessError, ValueError):
        print("Could not classify PR paths; running the nightly tier")
        return True
    return any(map(targets_nightly, changed_paths))


def verify_report(path):
    cases = list(ElementTree.parse(path).iter("testcase"))
    if not cases:
        raise SystemExit("The nightly tier ran zero tests")
    passed = 0
    observed = Counter()
    for case in cases:
        name = f"{case.get('file')}::{case.get('name')}"
        observed[name] += 1
        skipped = case.find("skipped")
        if skipped is not None:
            if name not in EXPECTED_SKIPS or EXPECTED_SKIPS[name] != skipped.get("message"):
                raise SystemExit(f"Unexpected nightly skip: {name} ({skipped.get('message')})")
        elif case.find("failure") is not None or case.find("error") is not None:
            raise SystemExit(f"Nightly case failed: {name}")
        else:
            passed += 1
    if not passed:
        raise SystemExit("The nightly tier recorded no passes")
    expected = Counter(EXPECTED_NODES)
    if observed != expected:
        raise SystemExit(
            f"Nightly node list mismatch: missing={expected - observed}, "
            f"unexpected={observed - expected}"
        )
    print(f"Nightly tier: {passed} passed, {len(cases) - passed} expected skips")


def main():
    if sys.argv[1:] == ["targeted"]:
        run = targeted_pr(os.environ["PR_BASE"], os.environ["PR_HEAD"])
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
            print(f"run={'true' if run else 'false'}", file=output)
    elif len(sys.argv) == 3 and sys.argv[1] == "verify":
        verify_report(sys.argv[2])
    else:
        raise SystemExit("usage: ci_nightly.py targeted | verify <junit-xml>")


if __name__ == "__main__":
    main()
