"""Select the marked workload on targeted PRs and verify the nightly report."""

import os
import subprocess
import sys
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
    for case in cases:
        name = f"{case.get('file')}::{case.get('name')}"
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
