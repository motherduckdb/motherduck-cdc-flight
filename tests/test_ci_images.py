"""CI's container images come from ECR Public's mirror of Docker Hub, not Docker Hub itself.

Docker Hub throttles GitHub's shared runner IPs ("toomanyrequests"), which failed every job that
starts a database. compose.yaml names each image behind CDC_IMAGE_PREFIX (empty by default, so local
runs and their containers are unchanged), and every workflow that starts a container sets it.
"""

import os
import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
PREFIX = "${CDC_IMAGE_PREFIX:-}"
MIRROR = "public.ecr.aws/docker/library/"
SCRIPT = ROOT / "scripts" / "ci_images.sh"


def test_every_compose_image_is_behind_the_prefix():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    images = {name: s["image"] for name, s in services.items() if "image" in s}
    assert images
    assert {n: i for n, i in images.items() if not i.startswith(PREFIX)} == {}


def test_every_workflow_that_starts_a_container_pulls_from_the_mirror():
    starting = {}
    for path in sorted(WORKFLOWS.glob("*.yml")):
        text = path.read_text()
        if re.search(r"docker (compose\b.*\bup\b|run\b)|scripts/ci_images\.sh", text):
            starting[path.name] = yaml.safe_load(text).get("env", {}).get("CDC_IMAGE_PREFIX")
    assert starting, "no workflow starts a container: the scan is vacuous"
    assert {name: prefix for name, prefix in starting.items() if prefix != MIRROR} == {}


def test_each_container_start_pulls_through_the_fallback_chain():
    """Every container a workflow starts is pulled by scripts/ci_images.sh: a source that refuses
    (Docker Hub's throttling, ECR Public's rate or data limits) falls through to the next."""
    starts = 0
    for path in sorted(WORKFLOWS.glob("*.yml")):
        for job in yaml.safe_load(path.read_text()).get("jobs", {}).values():
            for step in job.get("steps", []):
                run = step.get("run", "")
                assert not re.search(r"docker compose\b.*\bup\b", run), (path.name, run)
                assert not re.search(r"docker compose\b.*\bpull\b|docker pull\b", run), (
                    path.name,
                    run,
                )
                if "docker run" in run:
                    assert "$(scripts/ci_images.sh image " in run, (path.name, run)
                    starts += 1
                starts += run.count("scripts/ci_images.sh compose ")
    assert starts >= 6, starts  # ssh, mysql, the matrix, the replicas, nightly, decode-wedge


def test_the_chain_is_ecr_then_google_then_docker_hub():
    text = SCRIPT.read_text()
    assert '"${CDC_IMAGE_PREFIX-public.ecr.aws/docker/library/}"' in text
    assert '"${CDC_IMAGE_FALLBACKS-mirror.gcr.io/library/ docker.io/library/}"' in text


# --- the script itself, against a stub docker ---------------------------------------------


STUB = """#!/usr/bin/env bash
echo "${CDC_IMAGE_PREFIX-<unset>}|$*" >> "$STUB_LOG"
case " $* " in
  *" pull "*)
    # compose's source is CDC_IMAGE_PREFIX; a plain pull's is in the reference itself.
    case "$1" in compose) seen="${CDC_IMAGE_PREFIX-}|$*" ;; *) seen="|$*" ;; esac
    for bad in $STUB_FAIL; do
      case "$seen" in *"$bad"*) exit 1 ;; esac
    done ;;
esac
exit 0
"""


def run_script(tmp_path, *args, fail="", env=None):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    stub = bin_dir / "docker"
    stub.write_text(STUB)
    stub.chmod(0o755)
    log = tmp_path / "docker.log"
    log.write_text("")
    environ = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "STUB_LOG": str(log),
        "STUB_FAIL": fail,
        "CDC_IMAGE_PAUSE": "0",
        "CDC_IMAGE_PREFIX": MIRROR,
        **(env or {}),
    }
    done = subprocess.run(
        ["bash", str(SCRIPT), *args], env=environ, capture_output=True, text=True, timeout=30
    )
    return done, log.read_text().splitlines()


def test_compose_uses_the_first_source_that_pulls(tmp_path):
    done, calls = run_script(tmp_path, "compose", "--profile", "matrix", "--", "postgres13")
    assert done.returncode == 0, done.stderr
    assert calls == [
        f"{MIRROR}|compose --profile matrix pull postgres13",
        f"{MIRROR}|compose --profile matrix up -d --wait postgres13",
    ]


def test_compose_falls_through_and_ups_from_the_source_that_worked(tmp_path):
    """ECR refuses every try: Google's mirror serves, and `up` names its images, not ECR's."""
    done, calls = run_script(tmp_path, "compose", "-p", "x", "--", "a", "b", fail="public.ecr.aws")
    assert done.returncode == 0, done.stderr
    google = "mirror.gcr.io/library/"
    assert calls == [f"{MIRROR}|compose -p x pull a b"] * 3 + [
        f"{google}|compose -p x pull a b",
        f"{google}|compose -p x up -d --wait a b",
    ]
    assert "images from mirror.gcr.io/library/" in done.stderr


def test_compose_fails_when_every_source_refuses(tmp_path):
    done, calls = run_script(tmp_path, "compose", "--", "a", fail="|compose")
    assert done.returncode == 1
    assert not any(" up " in c for c in calls)
    assert len(calls) == 9  # three sources, three tries each
    assert "every source failed" in done.stderr


def test_image_prints_the_reference_it_pulled(tmp_path):
    done, calls = run_script(
        tmp_path, "image", "postgres:18.7", fail="public.ecr.aws mirror.gcr.io"
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "docker.io/library/postgres:18.7"
    assert calls[-1].endswith("|pull docker.io/library/postgres:18.7")


def test_an_empty_prefix_means_docker_hub_first(tmp_path):
    """The documented local fallback: CDC_IMAGE_PREFIX="" pulls the plain names first."""
    done, calls = run_script(tmp_path, "image", "alpine:3.21", env={"CDC_IMAGE_PREFIX": ""})
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "alpine:3.21"
