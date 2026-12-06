"""The PostgreSQL deploy golden: every deploy fixture's plan, pinned byte for byte.

For each variant in VARIANTS (the example deploy file plus one edit each), this plans the source's
Flights for an empty organization and records:
- the plan's digest (deploy_flights.digest) and each step's action;
- per command, the sha256 of the Desired's source_code, requirements_txt, config and secrets.

An empty organization is the whole input: `plan(md, src, version, mine=[], everyone=[])` reads
nothing from MotherDuck, so no fake is needed. Its state (the two empty listings) is pinned too,
as `md_state`.

Regeneration policy: tests/fixtures/deploy-golden.json is written ONLY by this script, run at a
base commit:

    git archive <base> | tar -x -C <dir>
    .venv/bin/python -I tests/deploy_golden.py --root <dir> > tests/fixtures/deploy-golden.json

The script puts <dir>/src first on sys.path and checks that cdc_flight was imported from there,
since the venv's editable install points at another checkout. A PR that intends to change a
PostgreSQL deploy output regenerates the table in its own PR, at its own base, saying why. Any
other PR must leave the table unchanged and green (tests/test_deploy_golden.py).
"""

import argparse
import hashlib
import json
import sys
import tempfile
from pathlib import Path

VERSION = "0.0.1"
SHA = "0123456789abcdef0123456789abcdef01234567"
RELEASE = "0.3.0"
ORG = "my-org"


def _host_key():
    """A fixed, valid ed25519 public host key (a public key, never a secret)."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    public = Ed25519PrivateKey.from_private_bytes(bytes(range(32))).public_key()
    return public.public_bytes(
        serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH
    ).decode()


SSH_BLOCK = (
    '[ssh]\nhost = "bastion.example.com"\nport = 22\nuser = "cdc_tunnel"\n'
    'host_key = "{host_key}"\nsecret = "cdc_ssh"\n'
)

# name -> (replacements on the example text, appended text, extra files {name: content-key})
# Shared with tests/test_deploy_golden.py: one list, so a fixture can't be generated but untested.
VARIANTS = {
    "example": ({}, "", {}),
    "token": (
        {'# [secrets]\n# package = "cdc_flight_pkg"': '[secrets]\npackage = "cdc_flight_pkg"'},
        "",
        {},
    ),
    "release": ({f'package = "{SHA}"': f'package = "{RELEASE}"'}, "", {}),
    "no_ca": ({'pg_ca = "rds-global"': "# pg_ca omitted"}, "", {}),
    "ca_rds_us_east_1": ({'pg_ca = "rds-global"': 'pg_ca = "rds-us-east-1"'}, "", {}),
    "ca_file": (
        {'pg_ca = "rds-global"': 'pg_ca_file = "ca/provider.pem"'},
        "",
        {"ca/provider.pem": "rds-us-east-1-pem"},
    ),
    "ssh": ({}, "{ssh}", {}),
    "ssh_ca_file": (
        {'pg_ca = "rds-global"': 'pg_ca_file = "ca/provider.pem"'},
        "{ssh}",
        {"ca/provider.pem": "rds-us-east-1-pem"},
    ),
    "membership_role": (
        {'# membership_secret = "cdc_pg_ro"': 'membership_secret = "cdc_pg_ro"'},
        "",
        {},
    ),
    "external_writer": (
        {
            '# heartbeat_writer = "external"': 'heartbeat_writer = "external"',
            "# heartbeat_interval_seconds = 60": "heartbeat_interval_seconds = 60",
        },
        "",
        {},
    ),
    "named_objects": (
        {
            '# publication = "shop_pub"': 'publication = "shop_pub"',
            '# heartbeat = "public.md_cdc_heartbeat"': 'heartbeat = "public.md_cdc_heartbeat"',
            '# slot = "md_cdc_shop"': 'slot = "md_cdc_shop"',
        },
        "",
        {},
    ),
    "no_create_objects": ({"create_objects = true": "create_objects = false"}, "", {}),
    "ingest_enabled": ({"[ingest]\nenabled = false": "[ingest]\nenabled = true"}, "", {}),
    "destructive_off": (
        {"[destructive]\nenabled = true": "[destructive]\nenabled = false"},
        "",
        {},
    ),
    "dropped_remove": (
        {'# [apply]\n# dropped_columns = "retire"': '[apply]\ndropped_columns = "remove"'},
        "",
        {},
    ),
    "deletes_soft": (
        {'# [apply]\n# dropped_columns = "retire"': '[apply]\ndeletes = "soft"'},
        "",
        {},
    ),
    "logs_off": ({"[logs]\nenabled = true": "[logs]\nenabled = false"}, "", {}),
    "logs_30_days": ({"days = 7 ": "days = 30 "}, "", {}),
    "alerts": (
        {},
        "\n[alerts]\nmuted_until = 2026-12-01T06:00:00Z\n[alerts.mirror_behind]\nthreshold = 30\n",
        {},
    ),
    "flight_overrides": (
        {},
        '\n[flights.apply]\nschedule = "*/5 * * * *"\ninstance = "F32"\nmax_runtime_sec = 1200\n'
        '[flights.backfill]\nname = "shop-backfill"\n',
        {},
    ),
}

FIELDS = ("source_code", "requirements_txt", "config", "secrets")


def _sha(value):
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()


def variant_text(root, name):
    """The variant's deploy file text and its extra files (name -> text)."""
    from cdc_flight.sources.postgres import ca

    edits, appended, files = VARIANTS[name]
    text = (Path(root) / "docs/deploy_flights.example.toml").read_text()
    for old, new in edits.items():
        if old not in text:
            raise SystemExit(f"variant {name}: the example has no {old!r}")
        text = text.replace(old, new)
    text += appended.replace("{ssh}", "\n" + SSH_BLOCK.format(host_key=_host_key()))
    contents = {"rds-us-east-1-pem": ca.RDS_US_EAST_1_PEM}
    return text, {path: contents[key] for path, key in files.items()}


def plan_variant(root, name):
    """The golden row of one variant."""
    from cdc_flight.deploy import deploy_flights as df

    text, files = variant_text(root, name)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "shop.toml"
        path.write_text(text)
        for relative, content in files.items():
            (Path(tmp) / relative).parent.mkdir(parents=True, exist_ok=True)
            (Path(tmp) / relative).write_text(content)
        src = df.load_source(path)
    mine, everyone = [], []
    steps = df.plan(None, src, VERSION, mine=mine, everyone=everyone)
    desired = {c: df.desired(src, c, {}, VERSION) for c in df.ORDER if c in src.commands()}
    return {
        "md_state": _sha({"mine": mine, "everyone": everyone}),
        "digest": df.digest(src.org, steps, src.alerts),
        "actions": {s.command: s.action for s in steps},
        "desired": {
            c: {field: _sha(getattr(d, field)) for field in FIELDS} for c, d in desired.items()
        },
    }


def generate(root):
    return {name: plan_variant(root, name) for name in VARIANTS}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", required=True, type=Path, help="an archive of the base commit")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    sys.path.insert(0, str(root / "src"))
    import cdc_flight

    imported = Path(cdc_flight.__file__).resolve()
    if root not in imported.parents:
        raise SystemExit(f"cdc_flight came from {imported}, not from {root}/src")
    print(f"cdc_flight from {imported}", file=sys.stderr)
    json.dump(generate(root), sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
