"""The built wheel and sdist hold exactly what's intended (pyproject's build targets).

The wheel is the cdc_flight package and its dist-info; the sdist is what a source build
needs plus the license files, never tests, the Dive, docs or scripts. The metadata names no
issue tracker (issues are off) and its README links resolve on PyPI.
"""

import re
import shutil
import subprocess
import tarfile
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
# The operations Dive's bundle (`npm run bundle`, untracked): when built, hatch_build.py ships
# it, with dive/src/meta.ts, in both artifacts. CI's dive job builds it and runs this file.
BUNDLE = ROOT / "dive/.build/index.tsx"
DIVE_WHEEL = {"cdc_flight/deploy/dive/index.tsx", "cdc_flight/deploy/dive/meta.ts"}
DIVE_SDIST = {"dive/.build/index.tsx", "dive/src/meta.ts"}


def tracked(prefix):
    out = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", prefix], capture_output=True, text=True, check=True
    ).stdout
    return {line for line in out.splitlines() if line}


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    if not shutil.which("uv"):
        pytest.skip("uv is not on PATH")
    out = tmp_path_factory.mktemp("dist")
    subprocess.run(["uv", "build", "-q", "-o", str(out), str(ROOT)], check=True, timeout=300)
    (wheel,) = out.glob("*.whl")
    (sdist,) = out.glob("*.tar.gz")
    return wheel, sdist


def test_the_wheel_is_the_package_and_its_dist_info(built):
    wheel, _ = built
    names = set(zipfile.ZipFile(wheel).namelist())
    package = {n for n in names if n.startswith("cdc_flight/")}
    dive = DIVE_WHEEL if BUNDLE.is_file() else set()
    assert package == {n.removeprefix("src/") for n in tracked("src/cdc_flight")} | dive
    info = {n.split("/", 1)[1] for n in names - package}
    assert info == {
        "METADATA", "WHEEL", "RECORD", "entry_points.txt", "licenses/LICENSE", "licenses/NOTICE",
    }  # fmt: skip


def test_the_sdist_is_the_source_build_and_the_license_files(built):
    _, sdist = built
    with tarfile.open(sdist) as tar:
        members = [m for m in tar.getmembers() if "/" in m.name]
    names = {m.name.split("/", 1)[1] for m in members}
    files = {m.name.split("/", 1)[1] for m in members if m.isfile()}
    expected = tracked("src/cdc_flight") | {
        "README.md", "CHANGELOG.md", "LICENSE", "NOTICE", "pyproject.toml", "PKG-INFO",
        "hatch_build.py",
        ".gitignore",  # hatchling always adds the root .gitignore
    }  # fmt: skip
    dive = DIVE_SDIST if BUNDLE.is_file() else set()
    assert files == expected | dive
    assert not {n for n in names - dive if n.split("/")[0] in ("tests", "docs", "scripts")}
    assert {n for n in files if n.startswith("dive/")} == dive


def test_the_metadata_has_no_issue_tracker_and_absolute_readme_links(built):
    wheel, _ = built
    with zipfile.ZipFile(wheel) as z:
        (name,) = [n for n in z.namelist() if n.endswith(".dist-info/METADATA")]
        metadata = z.read(name).decode()
    assert "Project-URL: Issues" not in metadata and "/issues" not in metadata
    assert "License-Expression: Apache-2.0" in metadata
    assert "Classifier: License ::" not in metadata  # PEP 639: the SPDX expression only
    body = metadata.split("\n\n", 1)[1]
    links = re.findall(r"\]\(([^)]+)\)", body)
    assert links and all(link.startswith(("https://", "#")) for link in links), links


def test_the_wheel_ships_the_dive_bundle_as_built(built):
    """The bundle cdc-flight-deploy dive uploads is the npm build's bytes, with no path from
    the build machine in it."""
    if not BUNDLE.is_file():
        pytest.skip("the Dive isn't bundled (npm run bundle in dive/; CI's dive job runs this)")
    wheel, _ = built
    with zipfile.ZipFile(wheel) as z:
        bundle = z.read("cdc_flight/deploy/dive/index.tsx")
        meta = z.read("cdc_flight/deploy/dive/meta.ts")
    assert bundle == BUNDLE.read_bytes()
    assert meta == (ROOT / "dive/src/meta.ts").read_bytes()
    text = bundle.decode()
    for path in (str(ROOT), "/home/", "/Users/", "/tmp/", "/runner/"):
        assert path not in text, path
    # esbuild's module comments are relative to dive/: one level up reaches the repository
    # (`// ../flights/actions.json`), never beyond it.
    assert "../../" not in text
    assert all(line.startswith("// ../flights/") for line in text.splitlines() if "../" in line)
