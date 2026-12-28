"""cdc-flight-deploy: the deploy tools as one package command, so an upgrade needs no checkout.

    cdc-flight-deploy flights <source>.toml [--apply --expect <digest>] ...
    cdc-flight-deploy dive --share md:_share/cdc_ops/<id> [--expect-user <owner> --apply]
    cdc-flight-deploy notifier <notifier>.toml [--apply --expect <digest>]
    cdc-flight-deploy file <source> [--revision N] [--out DIR]
    cdc-flight-deploy setup <action> [--source <id>] ...
    cdc-flight-deploy upgrade <installation>.toml [--json]
    cdc-flight-deploy upgrade <installation>.toml --apply|--resume <id> --expect <digest> | --abandon <id>

Each subcommand takes exactly its script's flags (scripts/deploy_flights.py, deploy_dive.py,
deploy_notifier.py) and prints the same plan; `file` prints or writes out a source's deploy
file saved in cdc_deploy.deploy_files (deploy_file.py); `upgrade` previews an upgrade of
several sources and the shared components to this release, and applies, resumes or abandons it
(upgrade_cli.py). Installed, `flights` deploys this release and the older ones it supports
(support.py); `dive` and `notifier` deploy this release's own.
"""

import importlib
import sys

from cdc_flight.deploy import origin

COMMANDS = {
    "flights": ("deploy_flights", "a source's Flights"),
    "dive": ("deploy_dive", "the operations Dive"),
    "notifier": ("deploy_notifier", "the notifier"),
    "file": ("deploy_file", "a source's saved deploy file (print or --out)"),
    "setup": ("setup_cli", 'set up a source with the org\'s "Setup" Flight'),
    "upgrade": ("upgrade_cli", "preview or apply an upgrade of the whole installation"),
}


def usage():
    lines = [
        "usage: cdc-flight-deploy {flights,dive,notifier,file,setup,upgrade} ...",
        "",
        "Plan and apply a source's Flights, the operations Dive or the notifier, export a "
        "source's saved deploy file, or preview and apply an upgrade of a whole installation, from this "
        f"release ({origin.version()}).",
        "",
    ]
    lines += [f"  {name:<9} {what}" for name, (_, what) in COMMANDS.items()]
    lines += ["", "cdc-flight-deploy <command> --help shows a command's flags."]
    return "\n".join(lines)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else list(argv)
    if not argv or argv[0] in ("-h", "--help"):
        print(usage())
        return 0 if argv else 2
    name, rest = argv[0], argv[1:]
    if name not in COMMANDS:
        print(usage(), file=sys.stderr)
        print(f"\ncdc-flight-deploy: unknown command {name!r}", file=sys.stderr)
        return 2
    module = importlib.import_module(f"cdc_flight.deploy.{COMMANDS[name][0]}")
    # argparse names the program after sys.argv[0]: show the subcommand in its usage.
    program, sys.argv[0] = sys.argv[0], f"cdc-flight-deploy {name}"
    try:
        return module.main(rest)
    finally:
        sys.argv[0] = program


if __name__ == "__main__":
    sys.exit(main())
