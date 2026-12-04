"""Plan and verify the PostgreSQL jobs for a GitHub Actions run."""

import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

SERVERS = {13: "postgres13", 16: "postgres", 18: "postgres18"}
PORTS = {13: 55413, 16: 55432, 18: 55418}


def non_sensitive(path):
    """Only ordinary Markdown files under docs qualify for the narrow PR matrix."""
    return path.startswith(b"docs/") and path.endswith(b".md")


def narrow_pull_request(pull_request):
    if any(label["name"] == "full-matrix" for label in pull_request["labels"]):
        return False
    base, head = (pull_request[side]["sha"] for side in ("base", "head"))
    # Treat renames as deletion plus addition, so a sensitive old path still counts.
    merge_base = subprocess.check_output(["git", "merge-base", base, head]).strip()
    paths = subprocess.check_output(
        ["git", "diff", "--name-only", "-z", "--no-renames", merge_base, head, "--"]
    ).split(b"\0")[:-1]
    return bool(paths) and all(map(non_sensitive, paths))


def plan(pull_request=False, *, narrow=False):
    tests = []
    for major, service in SERVERS.items():
        count = 6 if pull_request and major == 16 else 4
        if narrow and major != 16:
            tests.append(
                dict(
                    name=f"compatibility (PG{major})",
                    major=major,
                    service=service,
                    port=PORTS[major],
                    shard="",
                    shard_number=0,
                )
            )
            continue
        for shard in range(1, count + 1):
            tests.append(
                dict(
                    name=f"tests (PG{major}, shard {shard}/{count})",
                    major=major,
                    service=service,
                    port=PORTS[major],
                    shard=f"{shard}/{count}",
                    shard_number=shard,
                )
            )
    replicas = [
        dict(
            name=f"replica (PG{major} primary + standby)",
            major=major,
            primary_port=55600 + major,
            standby_port=55610 + major,
        )
        for major in (16, 18)
    ]
    return tests, replicas


def verify(expected, pages):
    """Compare the PostgreSQL jobs against the plan, keeping duplicate names visible."""
    prefixes = ("tests (PG", "compatibility (PG", "replica (PG")
    actual = Counter()
    for page in pages:
        for job in page["jobs"]:
            name = job["name"].rsplit(" / ", 1)[-1]
            if name.startswith(prefixes):
                actual[name, job["conclusion"]] += 1
    required = Counter((name, "success") for name in expected)
    if required != actual:
        raise SystemExit(
            f"PostgreSQL jobs differ from plan: missing={required - actual}, "
            f"unexpected={actual - required}"
        )
    print(f"All {len(expected)} planned PostgreSQL jobs passed")


def main():
    if sys.argv[1:] == ["verify"]:
        verify(json.loads(os.environ["EXPECTED_POSTGRES_JOBS"]), json.load(sys.stdin))
        return
    if sys.argv[1:] != ["plan"]:
        raise SystemExit("usage: ci_postgres.py plan|verify")
    is_pr = os.environ["GITHUB_EVENT_NAME"] == "pull_request"
    narrow = False
    if is_pr:
        try:
            event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
            narrow = narrow_pull_request(event["pull_request"])
        except (KeyError, OSError, TypeError, ValueError, subprocess.CalledProcessError):
            print("Could not classify the PR paths; using the full PostgreSQL matrix")
    tests, replicas = plan(is_pr, narrow=narrow)
    expected = [row["name"] for row in tests + replicas]
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"tests={json.dumps({'include': tests})}", file=output)
        print(f"replicas={json.dumps({'include': replicas})}", file=output)
        print(f"expected={json.dumps(expected)}", file=output)


if __name__ == "__main__":
    main()
