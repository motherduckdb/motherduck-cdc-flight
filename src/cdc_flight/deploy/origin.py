"""Where the deploy tools' code comes from: a repository checkout, or an installed release.

Checkout mode: this package is `<root>/src/cdc_flight/deploy`, `<root>/.git` exists and
`<root>/pyproject.toml` names the distribution (the scripts/ shims, or an editable install).
A deploy pins any merged commit or release tag, and reads the checkout (build_flight.pinned).

Installed mode: everything else. The tool itself must be installed from a package index (no
PEP 610 direct_url.json, the same rule as the Flight stub's own install check), and the source
file's `package` must be a release it may deploy: its own, or an older one that support.py
lists as DEPLOY, described by that release's committed manifest.
"""

import importlib.metadata
import json
import subprocess
import tomllib
from pathlib import Path

from cdc_flight.core.runtime import distribution

PACKAGE = distribution.NAME
HERE = Path(__file__).resolve().parent  # cdc_flight/deploy


class OriginError(ValueError):
    """A deploy this install can't make (refused before any network call)."""


def checkout_root(here=HERE):
    """The checkout this package is imported from, or None (installed mode)."""
    if here.parent.name != "cdc_flight" or here.parents[1].name != "src":
        return None
    root = here.parents[2]
    try:
        project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
    except (OSError, ValueError, KeyError):
        return None
    if not (root / ".git").exists() or project.get("name") != PACKAGE:
        return None
    return root


def _distribution():
    try:
        return importlib.metadata.distribution(PACKAGE)
    except importlib.metadata.PackageNotFoundError:
        return None


def installed_version():
    """This install's release X.Y.Z: from a package index, and what is imported."""
    dist = _distribution()
    if dist is None:
        raise OriginError(f"refused: {PACKAGE} isn't installed (no distribution metadata)")
    try:
        direct = json.loads(dist.read_text("direct_url.json") or "null")
    except ValueError:
        direct = True
    if direct:
        raise OriginError(
            f"refused: this {PACKAGE} is installed from a URL or a local path, not a package "
            f"index; run a release (uvx --from {PACKAGE}==X.Y.Z cdc-flight-deploy …), or "
            "scripts/ in a checkout"
        )
    init = Path(dist.locate_file("cdc_flight/__init__.py")).resolve()
    if init.parent != HERE.parent:
        raise OriginError(f"refused: cdc_flight is imported from {HERE.parent}, not from {PACKAGE}")
    return dist.version


def release(package, file="src.toml"):
    """Installed mode: `package` (from source `file`) must be a release this tool may deploy.
    Returns it."""
    from cdc_flight.deploy import build_flight, support

    version = installed_version()
    if not build_flight.released(package):
        raise OriginError(
            f"refused: {file} pins a commit ({str(package)[:12]}); a commit pin needs "
            "a checkout of it: run scripts/deploy_flights.py there"
        )
    tier = support.tier(package, version)
    if tier != support.DEPLOY:
        why = (
            f"can inspect release {package} and upgrade from it, but not deploy it"
            if tier == support.RECOGNISED
            else f"doesn't know release {package}"
        )
        raise OriginError(
            f'refused: {file} pins package = "{package}", and cdc-flight-deploy {version} {why}. '
            f'Set package = "{version}", or run release {package}\'s command: '
            f"uvx --from {distribution.name_of(package)}=={package} cdc-flight-deploy flights {file}"
        )
    return package


def version():
    """This code's version, for display: the checkout's pyproject, else the installed one."""
    root = checkout_root()
    if root is not None:
        return tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    dist = _distribution()
    return dist.version if dist else "unknown"


def describe():
    """Where the code comes from, for plan headers (display only, never in a digest)."""
    root = checkout_root()
    if root is None:
        return f"release {version()} (installed package)"
    head = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    return f"from the checkout at {head[:12] or 'unknown'} (version {version()})"
