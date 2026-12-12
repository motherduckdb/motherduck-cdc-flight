"""Print or write out a source's saved deploy file (docs/flights.md, "The deploy file in
MotherDuck"): the exact text an --apply saved in the table cdc_deploy.deploy_files.

usage: cdc-flight-deploy file <source> [--revision N] [--out DIR]

- Read only, with the Flights owner's token (motherduck_token). It never plans or applies:
  plan and apply the exported file as any other (`cdc-flight-deploy flights <file>`), so
  --expect keeps naming exactly the file that was planned.
- Without --out, it prints the deploy file's text, unchanged, to stdout.
- With --out DIR, it writes DIR/<source>.toml and each CA file the deploy file names at its
  saved relative path, so the file plans byte-identically. It writes nothing unless every path
  stays inside DIR and none exists yet; then it prints one JSON line naming what it wrote.
"""

import argparse
import json
import sys
from pathlib import Path

from cdc_flight.deploy import deploy_store

# Owner-facing, approved by the user on 2026-12-10.
NO_DATABASE = (
    "the MotherDuck database cdc_deploy doesn't exist, so no deploy file has been saved yet "
    "(docs/setup-manual.md, step 7)"
)
NO_FILE = (
    "the table cdc_deploy.deploy_files has no saved deploy file for source {source}: the "
    "source's next --apply saves one"
)
NO_REVISION = (
    "source {source} has no saved deploy file revision {n} in cdc_deploy.deploy_files; the "
    "latest is revision {latest}"
)
OUTSIDE = (
    "--out: the CA file path {path} in the saved deploy file points outside the folder {dir}; "
    "print the deploy file without --out, or change the path to one inside the deploy file's "
    "folder and --apply again"
)
SELF = (
    "--out: the CA file path {path} in the saved deploy file is the deploy file's own path in "
    "the folder {dir}; print the deploy file without --out, or rename the CA file and --apply "
    "again"
)
EXISTS = "--out: the file {path} already exists, and --out never overwrites; choose an empty folder"


def revision(n):
    value = int(n)
    if value < 1:
        raise argparse.ArgumentTypeError("a revision is 1 or more")
    return value


def targets(saved, out):
    """{path to write: text} for --out: the deploy file, then its CA files. SystemExit names
    the first path that leaves `out` or already exists."""
    root = out.resolve()
    deploy = out / f"{saved.source_id}.toml"
    files = {deploy: saved.toml}
    for rel, pem in sorted(saved.ca_files.items()):
        target = (out / rel).resolve()
        if Path(rel).is_absolute() or not target.is_relative_to(root) or target == root:
            raise SystemExit(OUTSIDE.format(path=rel, dir=out))
        if target == deploy.resolve():  # never in place of the deploy file
            raise SystemExit(SELF.format(path=rel, dir=out))
        files[out / rel] = pem
    for path in files:
        if path.exists():
            raise SystemExit(EXISTS.format(path=path))
    return files


def main(argv=None, con=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("source", help="the source id (the deploy file's `source`)")
    parser.add_argument(
        "--revision", type=revision, help="this saved revision (default: the latest)"
    )
    parser.add_argument(
        "--out",
        type=Path,
        metavar="DIR",
        help="write DIR/<source>.toml and its CA files instead of printing the deploy file",
    )
    args = parser.parse_args(argv)
    if con is None:
        from cdc_flight.deploy.deploy_flights import connect

        con = connect()
    store = deploy_store.Store(con)
    if not store.attach():
        raise SystemExit(NO_DATABASE)
    if args.revision is None:
        saved = store.latest(args.source)
    else:
        saved = store.revision(args.source, args.revision)
    if saved is None:
        latest = store.latest(args.source) if args.revision is not None else None
        if latest is None:
            raise SystemExit(NO_FILE.format(source=args.source))
        raise SystemExit(
            NO_REVISION.format(source=args.source, n=args.revision, latest=latest.revision)
        )
    if args.out is None:
        sys.stdout.write(saved.toml)
        return 0
    files = targets(saved, args.out)
    for path, text in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    print(
        json.dumps(
            dict(
                source=saved.source_id,
                revision=saved.revision,
                applied_at=saved.applied_at,
                applied_by=saved.applied_by,
                written=[str(p) for p in files],
            )
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
