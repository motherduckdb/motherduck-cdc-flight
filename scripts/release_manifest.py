"""Write, or check, a release's manifest (dev-docs/releases.md).

    release_manifest.py write <version> [--recognised] [--out DIR]
    release_manifest.py check <version> [--out DIR]

It reads whatever `cdc_flight` is importable: a checkout of the release's tag (PYTHONPATH), or
the release's installed wheel. The generation is cdc_flight/deploy/manifest.py of THIS
checkout, loaded by path, so it can describe releases that predate that module.
"""

import argparse
import importlib.util
import json
import sys
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "src" / "cdc_flight" / "deploy" / "manifest.py"
_spec = importlib.util.spec_from_file_location("release_manifest_source", SOURCE)
manifest = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(manifest)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["write", "check"])
    parser.add_argument("version")
    parser.add_argument("--recognised", action="store_true")
    parser.add_argument("--out", type=Path, default=manifest.MANIFESTS)
    args = parser.parse_args(argv)
    folder = args.out / args.version
    recognised = args.recognised
    if args.action == "check" and (folder / "manifest.json").exists():
        recognised = "commands" not in json.loads((folder / "manifest.json").read_text())
    expected = manifest.files(args.version, recognised=recognised)
    if args.action == "check":
        differ = manifest.differences(folder, expected)
        if differ:
            print(f"release manifest {args.version} differs from the code: {', '.join(differ)}")
            return 1
        print(f"release manifest {args.version} matches the code")
        return 0
    if folder.exists():
        print(f"{folder} exists: a release's manifest is written once", file=sys.stderr)
        return 1
    for name, text in expected.items():
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        (folder / name).write_text(text)
    print(f"wrote {folder} ({len(expected)} files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
