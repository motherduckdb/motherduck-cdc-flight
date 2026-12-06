"""Verify the mysql CI job's JUnit report: the MySQL lane fails closed.

A missing server already fails (CDC_REQUIRE_MYSQL). This also fails a run that collected no MySQL
tests, recorded no pass, or skipped one: a skip that isn't listed in EXPECTED_SKIPS (exact node
and reason) means a test silently didn't run. The node list itself isn't fixed, so MySQL tests can
be added without editing this file.
"""

import sys
from xml.etree import ElementTree

# Exact node -> reason. Empty today: every MySQL test runs on both versions.
EXPECTED_SKIPS = {}


def verify_report(path):
    cases = list(ElementTree.parse(path).iter("testcase"))
    if not cases:
        raise SystemExit("The MySQL lane ran zero tests")
    passed = 0
    for case in cases:
        name = f"{case.get('file')}::{case.get('name')}"
        skipped = case.find("skipped")
        if skipped is not None:
            if EXPECTED_SKIPS.get(name) != skipped.get("message"):
                raise SystemExit(f"Unexpected MySQL skip: {name} ({skipped.get('message')})")
        elif case.find("failure") is not None or case.find("error") is not None:
            raise SystemExit(f"MySQL case failed: {name}")
        else:
            passed += 1
    if not passed:
        raise SystemExit("The MySQL lane recorded no passes")
    print(f"MySQL lane: {passed} passed, {len(cases) - passed} expected skips")


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "verify":
        verify_report(sys.argv[2])
    else:
        raise SystemExit("usage: ci_mysql.py verify <junit-xml>")


if __name__ == "__main__":
    main()
