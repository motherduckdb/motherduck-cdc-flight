"""The PostgreSQL deploy golden: every deploy fixture's plan, pinned byte for byte.

For each variant in VARIANTS (the example deploy file plus one edit each), this records:
- **fresh:** the plan for an empty organization (`plan(md, src, version, mine=[], everyone=[])`
  reads nothing from MotherDuck): its digest, each step's action, and per command the sha256 of the
  Desired's source_code, requirements_txt, config and secrets;
- **seeded:** an existing deployment re-planned. tests/test_deploy_flights.py's FakeMD (from the
  same archive) applies the fresh plan, then the source is planned again. Its digest, actions
  (expected: unchanged, except opted out) and the seeded listing's sha256 (`md_state`) are pinned,
  so a change that makes a deployed PostgreSQL source plan anything but unchanged fails. Flight ids
  come from a counter, not uuid4, so the rows are stable.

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


def load_variant(root, name):
    from cdc_flight.deploy import deploy_flights as df

    text, files = variant_text(root, name)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "shop.toml"
        path.write_text(text)
        for relative, content in files.items():
            (Path(tmp) / relative).parent.mkdir(parents=True, exist_ok=True)
            (Path(tmp) / relative).write_text(content)
        return df.load_source(path)


class _Ids:
    """uuid4's stand-in for the fake's Flight ids: 00000000-...-000000000001, -2, ..."""

    def __init__(self):
        self.n = 0

    def uuid4(self):
        import uuid

        self.n += 1
        return uuid.UUID(int=self.n)


def fake_md_module():
    import test_deploy_flights

    return test_deploy_flights


def seeded(src):
    """An organization holding this source's Flights as the fresh plan creates them: (md, the
    re-plan's steps)."""
    from cdc_flight.deploy import deploy_flights as df

    fake = fake_md_module()
    real, fake.uuid = fake.uuid, _Ids()
    try:
        md = fake.FakeMD(secrets=("cdc_pg", "cdc_pg_ro", "cdc_flight_pkg", "cdc_ssh"))
        steps = df.plan(md, src, VERSION)
        df.apply(md, src, VERSION, df.digest(src.org, steps, src.alerts))
    finally:
        fake.uuid = real
    return md, df.plan(md, src, VERSION)


def seeded_row(src, md, steps):
    from cdc_flight.deploy import deploy_flights as df

    listing = sorted(md.flights(True), key=lambda f: f["flight_name"])
    return {
        "md_state": _sha(listing),
        "digest": df.digest(src.org, steps, src.alerts),
        "actions": {s.command: s.action for s in steps},
    }


def plan_variant(root, name):
    """The golden row of one variant."""
    from cdc_flight.deploy import deploy_flights as df

    src = load_variant(root, name)
    mine, everyone = [], []
    steps = df.plan(None, src, VERSION, mine=mine, everyone=everyone)
    desired = {c: df.desired(src, c, {}, VERSION) for c in df.ORDER if c in src.commands()}
    md, again = seeded(src)
    return {
        "fresh": {
            "md_state": _sha({"mine": mine, "everyone": everyone}),
            "digest": df.digest(src.org, steps, src.alerts),
            "actions": {s.command: s.action for s in steps},
        },
        "seeded": seeded_row(src, md, again),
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
    sys.path[:0] = [str(root / "src"), str(root / "tests")]
    import cdc_flight

    for label, module in (("cdc_flight", cdc_flight), ("the fake MD", fake_md_module())):
        imported = Path(module.__file__).resolve()
        if root not in imported.parents:
            raise SystemExit(f"{label} came from {imported}, not from {root}")
        print(f"{label} from {imported}", file=sys.stderr)
    json.dump(generate(root), sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
