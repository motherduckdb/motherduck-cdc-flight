"""Build a Flight's source: a short stub, plus a one-line requirements_txt that installs
the package (cdc_flight.distribution.NAME) from GitHub at one merged commit (see stub() and
docs/flights.md, "Package install"). Every Flight is a package Flight. The install is
anonymous; --token-secret installs with a read-only GitHub token instead (a private copy
of the repository).

    python scripts/build_flight.py <command> <output> --package <SHA> [--token-secret <name>]
        [owner flags] [--pg-ca …]
"""

import argparse
import ast
import dataclasses
import json
import re
import ssl
import subprocess
import sys
import tomllib
import urllib.error
import urllib.request
from pathlib import Path

from cdc_flight.core.runtime import distribution
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
from cdc_flight.deploy import origin

# Each command's entry function in cdc_flight/cli.py (tests/authority_scan.py follows its
# imports; scripts/check_package.py reads this dict from the source).
ENTRY = {
    "preflight": "main",
    "ingest": "main",
    "apply": "apply_main",
    "backfill": "backfill_main",
    "compact": "compact_main",
    "table-action": "table_action_main",
    "table-membership": "table_membership_main",
    "quarantine": "quarantine_main",
    "epoch": "epoch_main",
    "delete-source": "delete_source_main",
    "setup": "setup_main",
}
# Org-wide commands: one Flight per org, never part of a source's deploy, with no OWNER.
ORG_COMMANDS = frozenset({"setup"})
# Action Flights carry the owner's settings in the stub (OWNER), never in config.
# Each action command's Owner class (module, class name): its settings are the flags.
ACTION_COMMANDS = {
    "table-action": "core.actions.action_flight",
    "table-membership": "membership_flight",
    "quarantine": "core.actions.quarantine_flight",
    "epoch": "epoch_flight",
    "delete-source": "delete_source_flight",
}
# The PostgreSQL commands (PostgreSQL's deploy spec): --pg-ca bakes verify-full TLS into these
# (pg_ca.py). tests/test_authority.py pins this to the commands whose imports reach pg_ca.
from cdc_flight.sources.postgres.deploy_spec import SOURCE_COMMANDS as PG_COMMANDS  # noqa: E402

# MotherDuck's Flight source limit (the build.flight_source_bytes budget).
LIMIT = 200_000
# The Flight Explainer charts (package data, so an installed deploy has them).
CHARTS = Path(__file__).resolve().parent / "charts"


def literals(text):
    """A stub's top-level literal settings, as `NAME = value` lines (COMMAND, the
    expected SHA and version, OWNER, PG_CA); never executed."""
    lines = []
    for node in ast.parse(text).body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
            name = getattr(node.targets[0], "id", "")
            if name == "PG_CA_PEM":  # a CA file: summarized, never printed
                from cdc_flight.sources.postgres import ca as pg_ca

                try:
                    shown = pg_ca.summary(*pg_ca.normalize_pem(node.value.value))
                except (pg_ca.CAError, ssl.SSLError, ValueError, TypeError) as exc:
                    shown = f"not a valid CA file: {exc}"
                lines.append(f"{name} = <{shown}>")
            elif name:
                lines.append(f"{name} = {node.value.value!r}")
    return lines


def owner_settings(command, owner):
    """The OWNER literal's values: required for an action command, refused otherwise.
    Validated here, so a bad identifier or Flight id fails the build."""
    if command not in ACTION_COMMANDS:
        if owner:
            raise ValueError(f"{command} takes its settings from config, not owner settings")
        return None
    if not owner:
        raise ValueError(f"{command} needs owner settings (--source, --backfill-flight, ...)")
    import importlib

    module = importlib.import_module(f"cdc_flight.{ACTION_COMMANDS[command]}")
    return module.Owner.from_dict(owner)


def owner_literal(owner, fields=None):
    """The OWNER JSON. `heartbeat_writer` only when `external` (replica capture): a
    primary source's stub bakes exactly what it baked before the field existed."""
    values = dataclasses.asdict(owner)
    if fields is not None:  # the pinned release's Owner reads only its own fields
        values = {k: v for k, v in values.items() if k in fields}
    if values.get("heartbeat_writer") == "self":
        del values["heartbeat_writer"]
    return json.dumps(values, sort_keys=True)


def fill(template, **values):
    """The template with each placeholder name replaced by its value, in one pass: a
    value (an owner setting) is never searched for placeholders."""
    names = sorted(values, key=len, reverse=True)
    return re.sub("|".join(map(re.escape, names)), lambda m: values[m.group()], template)


def _ssh_settings(command, ssh, token):
    """The checked SSH tunnel settings of a stub (ssh_tunnel.check_settings), or None."""
    if ssh is None:
        return None
    from cdc_flight.sources.postgres import ssh_tunnel

    if command not in PG_COMMANDS:
        raise ValueError(f"--ssh: {command} doesn't connect to PostgreSQL")
    ssh = ssh_tunnel.check_settings(ssh)
    # The key's variable must never be a config key (a run could set it) or the install token.
    variable = ssh_tunnel.key_variable(ssh["secret"])
    if variable in FLIGHT_CONFIG[command] or variable in TOKEN_NAMES or ssh["secret"] == token:
        raise ValueError(f"--ssh-secret: {ssh['secret']!r} can't hold the SSH key")
    return ssh


def _settings(command, owner, pg_ca, pg_ca_file=None):
    """The checked OWNER and PG_CA settings of a stub. `pg_ca_file`: a CA file's text
    (pg_ca.check_file), exclusive with `pg_ca`."""
    if pg_ca is not None and pg_ca_file is not None:
        raise ValueError("--pg-ca and --pg-ca-file are exclusive: name one CA")
    if pg_ca_file is not None and command not in PG_COMMANDS:
        raise ValueError(f"--pg-ca-file: {command} doesn't connect to PostgreSQL")
    if pg_ca is not None:
        from cdc_flight.sources.postgres import ca as cas

        if command not in PG_COMMANDS:
            raise ValueError(f"--pg-ca: {command} doesn't connect to PostgreSQL")
        if pg_ca not in cas.CAS:
            raise ValueError(f"--pg-ca: unknown CA {pg_ca!r}; known: {sorted(cas.CAS)}")
    declared = set(TOKEN_NAMES) & set(FLIGHT_CONFIG[command])
    if declared:
        # Config is set by anyone who can run the Flight; the install token's variables
        # must never be declared config keys (docs/flights.md, "Package install").
        raise ValueError(f"{command} declares the install token {sorted(declared)} as config")
    return owner_settings(command, owner)


# The package Flight (--package <SHA>): requirements_txt installs the package from GitHub
# at one commit, anonymously, or with a read-only token from a Flights secret (default
# name TOKEN_SECRET, key TOKEN_KEY, upper case so uv expands it in the URL) for a private
# copy of the repository. The source is a stub.
PACKAGE = distribution.NAME
REPOSITORY = distribution.REPOSITORY
TOKEN_SECRET = "cdc_flight_pkg"
TOKEN_KEY = "CDC_FLIGHT_GITHUB_TOKEN"
# The variables the token is injected as: the bare key and the secret-prefixed alias.
TOKEN_NAMES = (TOKEN_KEY, f"{TOKEN_SECRET}_{TOKEN_KEY}")
MAIN_REF = "origin/main"
# What a package build reads from the checkout: these must be the pinned commit's.
CLEAN = ("src", "scripts", "pyproject.toml")


# A release: X.Y.Z, or a release candidate X.Y.ZrcN, in PEP 440's canonical form (what the
# tag vX.Y.Z[rcN], pyproject's version and the installed metadata all say).
RELEASE = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:rc[0-9]+)?")


def released(package):
    """True for a PyPI release (X.Y.Z or X.Y.ZrcN), False for a commit SHA."""
    return bool(RELEASE.fullmatch(package or ""))


PYPI_JSON = "https://pypi.org/pypi/{package}/{version}/json"


def _fetch(url):
    """(status, body) of a GET; (None, None) when PyPI can't be reached."""
    try:
        with urllib.request.urlopen(url, timeout=15) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except (urllib.error.URLError, TimeoutError, OSError):
        return None, None


def on_pypi(version, fetch=_fetch):
    """Refuse a release that PyPI doesn't serve: its tag can exist before (or without) the
    publish, and a Flight pinned to it would fail its install on every run. PyPI must
    return 200 for the version (X.Y.Z or X.Y.ZrcN), with at least one file, not yanked."""
    status, body = fetch(PYPI_JSON.format(package=PACKAGE, version=version))
    if status is None:
        raise ValueError(f"--package {version}: PyPI couldn't be reached to check the release")
    if status != 200:
        raise ValueError(f"--package {version}: not on PyPI (HTTP {status}); publish it first")
    try:
        data = json.loads(body)
        files, yanked = data.get("urls") or [], bool(data["info"].get("yanked"))
    except (ValueError, KeyError, TypeError, AttributeError):
        raise ValueError(f"--package {version}: PyPI's answer couldn't be read") from None
    if not files:
        raise ValueError(f"--package {version}: PyPI lists no files for it")
    if yanked:
        raise ValueError(f"--package {version}: it is yanked on PyPI")


def requirements(sha, token=None, ssh=False, extra=None):
    """The package Flight's requirements_txt: one line, the same for every command.

    A release (X.Y.Z) installs `==X.Y.Z` from PyPI, anonymously: its dependencies are
    pinned exactly in its metadata. A commit installs from GitHub, anonymously or with
    `token` (the secret's name; any name gives the same line): the token is the password,
    under a fixed user name: when authentication fails, git prints the URL's user name
    (a token there would be in the run's log), never its password. `ssh`: the `[ssh]` extra
    (the SSH tunnel's pinned dependencies), for a source with a tunnel. `extra`: the source
    database type's extra (its deploy spec's, MySQL's "mysql"), sorted with ssh; None adds none,
    so a PostgreSQL line is unchanged."""
    extras = sorted({*(["ssh"] if ssh else []), *([extra] if extra else [])})
    package = f"{PACKAGE}[{','.join(extras)}]" if extras else PACKAGE
    if released(sha):
        if token:
            raise ValueError("a PyPI release installs anonymously: no token secret")
        return f"{package}=={sha}\n"
    scheme, host, path = REPOSITORY
    userinfo = f"x-access-token:${{{TOKEN_KEY}}}@" if token else ""
    return f"{package} @ git+{scheme}://{userinfo}{host}{path}@{sha}\n"


def pinned(sha, repo=None, main_ref=MAIN_REF):
    """The package version for `sha`: a full commit SHA, or a release X.Y.Z (its tag
    vX.Y.Z's commit). The commit must be merged into main_ref and checked out, clean, in
    repo: the stub's literals and config template come from this checkout, so they must be
    the pinned commit's. A release's pyproject version must be X.Y.Z."""

    if repo is None:
        repo = origin.checkout_root()
        if repo is None:
            raise ValueError("--package: pinning a commit or tag needs a checkout")

    def git(*args):
        return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)

    release = released(sha)
    if release:
        tag = git("rev-parse", "--verify", "-q", f"refs/tags/v{sha}^{{commit}}")
        if tag.returncode:
            raise ValueError(f"--package: no tag v{sha} in this checkout (git fetch --tags)")
        version, sha = sha, tag.stdout.strip()
    elif not re.fullmatch(r"[0-9a-f]{40}", sha or ""):
        raise ValueError(
            "--package takes a full 40-hex commit SHA or a released version X.Y.Z, never a branch"
        )

    if git("cat-file", "-e", f"{sha}^{{commit}}").returncode:
        raise ValueError(f"--package: {sha} isn't a commit in this checkout")
    if git("merge-base", "--is-ancestor", sha, main_ref).returncode:
        raise ValueError(f"--package: {sha} isn't merged into {main_ref} (or it is missing)")
    if git("rev-parse", "HEAD").stdout.strip() != sha:
        raise ValueError(f"--package: build from a checkout of {sha}, not of HEAD")
    # src/ (the OWNER check, this template, the charts), scripts/ (the shims) and
    # pyproject.toml (the version).
    if git("status", "--porcelain", "--", *CLEAN).stdout:
        raise ValueError(f"--package: uncommitted changes under {', '.join(CLEAN)}")
    project = tomllib.loads((Path(repo) / "pyproject.toml").read_text())["project"]
    if project["name"] != PACKAGE:
        raise ValueError(f"--package: pyproject names {project['name']!r}, not {PACKAGE!r}")
    if release and project["version"] != version:
        raise ValueError(f"--package: tag v{version}'s pyproject says {project['version']}")
    return project["version"]


def release_version(package, file="src.toml"):
    """The version a deploy of `package` builds: pinned() in a checkout; installed, a
    release this tool may deploy (origin.release)."""
    if origin.checkout_root() is None:
        return origin.release(package, file)
    return pinned(package)


STUB = """# cdc_flight Flight stub. The code is the DIST_NAME_TEXT package, which this
# Flight's requirements_txt installs INSTALL_FROMINSTALL_HOW Built by scripts/build_flight.py --package.
import importlib.metadata, json, os, sys, urllib.parse
from pathlib import Path

COMMAND = COMMAND_VALUE
EXPECTED_SHA = SHA_VALUE
EXPECTED_VERSION = VERSION_VALUE
OWNER_LINEPG_CA_LINEPOP_TOKEN

def installed():
    \"\"\"True if the installed package is EXPECTED_VERSION and is what imports: from the
    expected GitHub repository at EXPECTED_SHA (its PEP 610 direct_url.json), or, with no
    EXPECTED_SHA (a PyPI release), from a package index (no direct_url.json).\"\"\"
    try:
        dist = importlib.metadata.distribution(DIST_NAME_VALUE)
        info = json.loads(dist.read_text("direct_url.json") or "{}")
    except (importlib.metadata.PackageNotFoundError, ValueError):
        dist, info = None, {}
    info = info if isinstance(info, dict) else {}
    vcs = info["vcs_info"] if isinstance(info.get("vcs_info"), dict) else {}
    url = urllib.parse.urlsplit(str(info.get("url", "")))
    # Compared without any userinfo (it may hold the token), and never printed.
    source = (url.scheme, url.netloc.rpartition("@")[2], url.path) == REPOSITORY
    found = dict(version=dist and dist.version, commit=vcs.get("commit_id"), vcs=vcs.get("vcs"))
    if EXPECTED_SHA is None:  # a PyPI release: any direct URL (VCS, file, local) isn't it
        source = dist is not None and not info
        ok = found["version"] == EXPECTED_VERSION and source
    else:
        ok = found == dict(version=EXPECTED_VERSION, commit=EXPECTED_SHA, vcs="git") and source
    if ok:
        import cdc_flight

        init = Path(dist.locate_file("cdc_flight/__init__.py")).resolve()
        ok = Path(cdc_flight.__file__).resolve() == init
    status = "ok" if ok else "failed"
    fields = [f"{k}={v}" for k, v in found.items()] + [f"source={'ok' if source else 'mismatch'}"]
    if not ok:
        where = f"expected_commit={EXPECTED_SHA}" if EXPECTED_SHA else "expected_source=index"
        fields += [f"expected_version={EXPECTED_VERSION}", where]
    print(" ".join(["pg-cdc-flight-stub version_check", status, *fields]), flush=True)
    return ok


if not installed():
    raise SystemExit(1)
sys.argv = ["main.py", COMMAND]ARGV
BAKEfrom cdc_flight.cli import main

main()
"""


# The stub's install sentence and token block: a token install hides the token from
# cdc_flight code; an anonymous one has nothing to hide.
TOKEN_STUB = (
    ", with the read-only token\n# in the Flights secret SECRET_NAME.",
    """
# The token is for the install only: cdc_flight code never sees it.
for name in TOKEN_NAMES:
    os.environ.pop(name, None)
""",
)
ANONYMOUS_STUB = (", anonymously.\n#", "\n")


def stub(
    command,
    sha,
    version,
    owner=None,
    pg_ca=None,
    token=None,
    dropped_columns=None,
    logs_days=None,
    deletes=None,
    ssh=None,
    pg_ca_file=None,
    source_kind=None,
    kind_lines=None,
    connect=None,
    schema_policy=None,
    concurrency=None,
    release=None,
):
    """A package Flight's source: no secret, no URL, no code beyond the version check.
    `sha` (a commit, or a release X.Y.Z) must be what pinned() took. `token`: the name of
    the Flights secret the install's token comes from (requirements() with token), so the stub hides the token; None, an
    anonymous install, has nothing to hide. `dropped_columns`: the source's default for a
    column dropped at the source (drop_mode.py), baked into apply and table-action only
    when it isn't the default, so a default stub is unchanged; `deletes` (deletes_mode.py)
    likewise. `logs_days`: the run logs'
    retention (run_logs.py), an int from 1 to 30, baked into every command; None (logs
    off) leaves the stub unchanged. `ssh`: the SSH tunnel's settings (ssh_tunnel.SETTINGS),
    baked into a PostgreSQL command; None leaves the stub unchanged. `pg_ca_file`: a CA
    file's text, checked (pg_ca.check_file), normalized and baked with its sha256 in place
    of a named CA. `source_kind`: a non-PostgreSQL source database type, baked first
    (`SOURCE_KIND`, core.kinds.bake); None, as for every PostgreSQL stub, leaves the stub unchanged.
    `kind_lines`: the type's own (literal lines, bake code) (DeploySpec.bake_lines), right after
    SOURCE_KIND and before SSH; it needs `source_kind`. `schema_policy`: {setting: mode}, the
    source's schema policy defaults (schema_policy.py), baked into apply and table-action
    only when a mode isn't its default, so a default stub is unchanged. `concurrency`: the
    queue's `[backfill] concurrency`, baked into backfill only when it isn't the default.
    `release`: the pinned release's facts (manifest.facts) when it may differ from this code:
    "its default" above then means that release's, and OWNER holds only its Owner's fields."""
    owner = _settings(command, owner, pg_ca, pg_ca_file)
    ssh = _ssh_settings(command, ssh, token)
    from cdc_flight.core.apply import deletes_mode, drop_mode
    from cdc_flight.core.apply import schema_policy as policy
    from cdc_flight.core.backfill import concurrency as slots
    from cdc_flight.core.runtime import run_logs

    if concurrency is not None:
        slots.check(concurrency)
        if command not in slots.COMMANDS:
            raise ValueError(f"concurrency: {command} doesn't run backfills")
    if logs_days is not None:
        run_logs.check(logs_days)

    if dropped_columns is not None:
        drop_mode.check(dropped_columns)
        if command not in drop_mode.COMMANDS:
            raise ValueError(f"--dropped-columns: {command} doesn't apply dropped columns")
    if deletes is not None:
        deletes_mode.check(deletes)
        if command not in deletes_mode.COMMANDS:
            raise ValueError(f"--deletes: {command} doesn't apply deletes")
    for setting, mode in (schema_policy or {}).items():
        policy.check(setting, mode)
        if command not in policy.COMMANDS:
            raise ValueError(f"{setting}: {command} doesn't apply schema changes")
    of_release = release["commands"][command] if release else {}

    def default(setting, own):
        entry = of_release.get("bake", {}).get(setting)
        return own if entry is None else entry["default"]

    owner_line, argv = "", ""
    if owner is not None:
        values = owner_literal(owner, of_release.get("owner_fields"))
        owner_line = f"OWNER = {values!r}\n"
        argv = ' + ["--owner", OWNER]'
    pg_ca_line, bake = "", ""
    if source_kind is not None:
        from cdc_flight.core import kinds

        kinds.get(source_kind)  # an unregistered kind fails the build
        if source_kind == kinds.POSTGRES:
            raise ValueError("a PostgreSQL stub bakes no source kind")
        pg_ca_line = f"SOURCE_KIND = {source_kind!r}\n"
        bake = "from cdc_flight.core import kinds\n\nkinds.bake(SOURCE_KIND)\n"
    if kind_lines is not None and any(kind_lines):
        if source_kind is None:
            raise ValueError("a type's own stub lines need its SOURCE_KIND")
        pg_ca_line += kind_lines[0]
        bake += kind_lines[1]
    if connect is not None:
        from cdc_flight.core.runtime import source_connect

        pg_ca_line += f"SOURCE_CONNECT = {source_connect.literal(connect)}\n"
        bake += (
            "from cdc_flight.core.runtime import source_connect\n\n"
            "source_connect.bake(SOURCE_CONNECT)\n"
        )
    if ssh is not None:
        pg_ca_line += f"SSH = {json.dumps(ssh, sort_keys=True)}\n"
        bake += "from cdc_flight import ssh_tunnel\n\nssh_tunnel.bake(SSH)\n"
    if pg_ca is not None:
        pg_ca_line += f"PG_CA = {pg_ca!r}\n"
        bake += "from cdc_flight import pg_ca\n\npg_ca.bake(PG_CA)\n"
    if pg_ca_file is not None:
        from cdc_flight.sources.postgres import ca as cas

        try:
            pem, pin, _ = cas.check_file(pg_ca_file)
        except cas.CAError as exc:
            raise ValueError(f"--pg-ca-file: {exc}") from None
        pg_ca_line += f"PG_CA_PEM = {pem!r}\nPG_CA_SHA256 = {pin!r}\n"
        bake += "from cdc_flight import pg_ca\n\npg_ca.bake_pem(PG_CA_PEM, PG_CA_SHA256)\n"
    if dropped_columns not in (None, default("dropped_columns", drop_mode.DEFAULT)):
        pg_ca_line += f"DROPPED_COLUMNS = {dropped_columns!r}\n"
        bake += "from cdc_flight import drop_mode\n\ndrop_mode.bake(DROPPED_COLUMNS)\n"
    if deletes not in (None, default("deletes", deletes_mode.DEFAULT)):
        pg_ca_line += f"DELETES = {deletes!r}\n"
        bake += "from cdc_flight import deletes_mode\n\ndeletes_mode.bake(DELETES)\n"
    if concurrency not in (None, default("concurrency", slots.DEFAULT)):
        pg_ca_line += f"CONCURRENCY = {concurrency!r}\n"
        bake += (
            "from cdc_flight.core.backfill import concurrency\n\nconcurrency.bake(CONCURRENCY)\n"
        )
    for setting, mode in sorted((schema_policy or {}).items()):
        if mode != default(setting, policy.DEFAULTS[setting]):
            name = setting.upper()
            pg_ca_line += f"{name} = {mode!r}\n"
            bake += (
                "from cdc_flight.core.apply import schema_policy\n\n"
                f"schema_policy.bake({setting!r}, {name})\n"
            )
    if logs_days is not None:
        pg_ca_line += f"LOGS_DAYS = {logs_days!r}\n"
        bake += "from cdc_flight import run_logs\n\nrun_logs.bake(LOGS_DAYS)\n"
    install_how, pop_token = TOKEN_STUB if token else ANONYMOUS_STUB
    if released(sha):
        if token:
            raise ValueError("a PyPI release installs anonymously: no token secret")
        install_from, sha = "from PyPI at EXPECTED_VERSION", None
    else:
        install_from = "from GitHub at EXPECTED_SHA"
    return fill(
        fill(STUB, INSTALL_FROM=install_from, INSTALL_HOW=install_how, POP_TOKEN=pop_token),
        SECRET_NAME=token or TOKEN_SECRET,
        COMMAND_VALUE=repr(command),
        SHA_VALUE=repr(sha),
        VERSION_VALUE=repr(version),
        OWNER_LINE=owner_line,
        PG_CA_LINE=pg_ca_line,
        TOKEN_NAMES=repr((TOKEN_KEY, f"{token}_{TOKEN_KEY}") if token else TOKEN_NAMES),
        REPOSITORY=repr(REPOSITORY),
        DIST_NAME_VALUE=repr(PACKAGE),
        DIST_NAME_TEXT=PACKAGE,
        ARGV=argv,
        BAKE=bake,
    )


def chart(command):
    """The Flight Explainer chart for a command (cdc_flight/deploy/charts/<command>.mmd)."""
    return (CHARTS / f"{command}.mmd").read_text()


def write(
    command,
    output,
    sha,
    version,
    owner=None,
    pg_ca=None,
    token=None,
    dropped_columns=None,
    logs_days=None,
    deletes=None,
    ssh=None,
    pg_ca_file=None,
):
    """Write the stub to output and its side files next to it. `sha` and `version` must
    come from pinned()."""
    code = stub(
        command,
        sha,
        version,
        owner,
        pg_ca=pg_ca,
        token=token,
        dropped_columns=dropped_columns,
        logs_days=logs_days,
        deletes=deletes,
        ssh=ssh,
        pg_ca_file=pg_ca_file,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(code)
    output.with_suffix(".requirements.txt").write_text(
        requirements(sha, token=token, ssh=ssh is not None)
    )
    # The Flight's declared config: every key with a "" default, meaning "use the
    # default". Fill in CDC_SOURCE_ID and the secret's env name; CDC_TABLES is needed
    # only for the first preflight (unset, the registry is the table set).
    template = output.with_suffix(".config.json")
    template.write_text(json.dumps({key: "" for key in FLIGHT_CONFIG[command]}, indent=2))
    # The Flight Explainer chart: pass it as the Flight's metadata.chart (a full
    # replacement on every update). It is never part of the source.
    output.with_suffix(".chart.mmd").write_text(chart(command))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=sorted(ENTRY))
    parser.add_argument("output", type=Path)
    # A package Flight pinned to this commit (merged into main, checked out here): writes
    # the stub as output and its requirements_txt next to it. Required.
    # Or a PyPI release X.Y.Z, built from a checkout of its tag vX.Y.Z (anonymous only).
    parser.add_argument("--package", metavar="SHA|X.Y.Z", required=True)
    # A private copy of the repository: install with the read-only token in this Flights
    # secret (attach it to the Flight). Omitted, the install is anonymous.
    parser.add_argument("--token-secret", metavar="NAME")
    # Action Flights only: the owner's settings, baked into the stub.
    parser.add_argument("--source", dest="source_id")
    parser.add_argument("--database")
    parser.add_argument("--mirror", dest="mirror_database")
    parser.add_argument("--ops-database")
    parser.add_argument("--backfill-flight")
    parser.add_argument("--compact-flight")
    parser.add_argument("--slot")
    parser.add_argument("--publication")
    parser.add_argument("--heartbeat")
    parser.add_argument("--heartbeat-writer", choices=["self", "external"])
    parser.add_argument("--dsn-env")
    # PostgreSQL commands only: bake verify-full TLS against this CA (pg_ca.CAS).
    parser.add_argument("--pg-ca")
    # PostgreSQL commands only, instead of --pg-ca: bake this PEM file of CA certificates
    # (a self-signed root, intermediates allowed; pg_ca.check_file).
    parser.add_argument("--pg-ca-file", type=Path, metavar="PATH")
    # apply and table-action only: the source's default for a column dropped at the
    # source (retire | remove; drop_mode.py). Omitted: retire.
    parser.add_argument("--dropped-columns", choices=["retire", "remove"])
    # apply, backfill and table-action only: what a source delete does to the mirror row
    # (hard | soft; deletes_mode.py). Omitted: hard.
    parser.add_argument("--deletes", choices=["hard", "soft"])
    # Every command: write each run's structured log lines to cdc_ops.run_logs, kept this
    # many days (1-30; run_logs.py). Omitted: logs off.
    parser.add_argument("--logs-days", type=int)
    # PostgreSQL commands only: connect through an SSH bastion (ssh_tunnel.py), all five
    # or none. The private key is in the Flights secret --ssh-secret (key SSH_PRIVATE_KEY).
    parser.add_argument("--ssh-host")
    parser.add_argument("--ssh-port", type=int)
    parser.add_argument("--ssh-user")
    parser.add_argument("--ssh-host-key", metavar="'TYPE BASE64'")
    parser.add_argument("--ssh-secret", metavar="NAME")
    args = parser.parse_args(argv)
    ssh_args = {
        k: getattr(args, f"ssh_{k}") for k in ("host", "port", "user", "host_key", "secret")
    }
    owner = {
        k: v
        for k, v in vars(args).items()
        if k
        not in (
            "command",
            "output",
            "pg_ca",
            "pg_ca_file",
            "package",
            "token_secret",
            "dropped_columns",
            "logs_days",
            "deletes",
        )
        and not k.startswith("ssh_")
        and v is not None
    }
    given = [v is not None for v in ssh_args.values()]
    if any(given) and not all(given):
        raise SystemExit(
            "build_flight.py: --ssh-host, --ssh-port, --ssh-user, --ssh-host-key and --ssh-secret go together"
        )
    ssh = ssh_args if all(given) else None
    try:
        if origin.checkout_root() is None:
            # One stub at a time is a checkout tool; an installed release deploys whole sources.
            raise ValueError(
                "builds stubs from a checkout; to deploy a release use cdc-flight-deploy"
            )
        version = pinned(args.package)
        if released(args.package):
            on_pypi(args.package)
        pg_ca_file = None
        if args.pg_ca_file is not None:
            from cdc_flight.sources.postgres import ca as cas

            pg_ca_file = args.pg_ca_file.read_text()
            try:
                _, _, warnings = cas.check_file(pg_ca_file)
            except cas.CAError as exc:
                raise ValueError(f"--pg-ca-file: {exc}") from None
            for warning in warnings:
                print(f"build_flight.py: warning: {warning}", file=sys.stderr)
        token = args.token_secret
        if token is not None and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token):
            raise ValueError(f"--token-secret: {token!r} isn't a secret name")
        write(
            args.command,
            args.output,
            args.package,
            version,
            owner,
            args.pg_ca,
            token,
            dropped_columns=args.dropped_columns,
            logs_days=args.logs_days,
            deletes=args.deletes,
            ssh=ssh,
            pg_ca_file=pg_ca_file,
        )
    except OSError as exc:
        raise SystemExit(f"build_flight.py: --pg-ca-file: {exc.strerror}") from None
    except (TypeError, ValueError) as exc:
        raise SystemExit(f"build_flight.py: {exc}") from None
    how = f"token from {token}" if token else "anonymous install"
    print(
        f"{args.output.name}: stub for {PACKAGE} {version} at {args.package} ({how})",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main()
