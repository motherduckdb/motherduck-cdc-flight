"""CI's container images come from ECR Public's mirror of Docker Hub, not Docker Hub itself.

Docker Hub throttles GitHub's shared runner IPs ("toomanyrequests"), which failed every job that
starts a database. compose.yaml names each image behind CDC_IMAGE_PREFIX (empty by default, so local
runs and their containers are unchanged), and every workflow that starts a container sets it.
"""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
PREFIX = "${CDC_IMAGE_PREFIX:-}"
MIRROR = "public.ecr.aws/docker/library/"


def test_every_compose_image_is_behind_the_prefix():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    images = {name: s["image"] for name, s in services.items() if "image" in s}
    assert images
    assert {n: i for n, i in images.items() if not i.startswith(PREFIX)} == {}


def test_every_workflow_that_starts_a_container_pulls_from_the_mirror():
    starting = {}
    for path in sorted(WORKFLOWS.glob("*.yml")):
        text = path.read_text()
        if re.search(r"docker (compose\b.*\bup\b|run\b)", text):
            starting[path.name] = yaml.safe_load(text).get("env", {}).get("CDC_IMAGE_PREFIX")
    assert starting, "no workflow starts a container: the scan is vacuous"
    assert {name: prefix for name, prefix in starting.items() if prefix != MIRROR} == {}


def test_each_container_start_pulls_with_retries_first():
    """ECR Public allows unauthenticated pulls at 1 per second, and jobs start together."""
    for path in sorted(WORKFLOWS.glob("*.yml")):
        for job in yaml.safe_load(path.read_text()).get("jobs", {}).values():
            for step in job.get("steps", []):
                run = step.get("run", "")
                if re.search(r"docker compose\b.*\bup\b", run) or "docker run" in run:
                    assert re.search(
                        r"for i in .*docker (compose\b.*\bpull|pull)\b.*&& break", run
                    ), (
                        path.name,
                        run,
                    )
                    assert "${CDC_IMAGE_PREFIX}" in run or "docker compose" in run, (path.name, run)
