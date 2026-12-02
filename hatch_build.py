"""Build hook: ship the operations Dive's bundle with the package (cdc-flight-deploy dive).

dive/.build/index.tsx (`npm run bundle`, untracked) and dive/src/meta.ts (its description) go
into the sdist at the same paths, and into the wheel as cdc_flight/deploy/dive/, so a wheel
built from the sdist has them too. Without a bundle the build goes on without the Dive
(`cdc-flight-deploy dive` then says so), unless CDC_REQUIRE_DIVE_BUNDLE=1: the release workflow
sets it, so no release ships without its Dive.
"""

import os
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

FILES = {  # source path: path inside the wheel
    "dive/.build/index.tsx": "cdc_flight/deploy/dive/index.tsx",
    "dive/src/meta.ts": "cdc_flight/deploy/dive/meta.ts",
}


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        root = Path(self.root)
        if not (root / "dive/.build/index.tsx").is_file():
            if os.environ.get("CDC_REQUIRE_DIVE_BUNDLE") == "1":
                raise RuntimeError(
                    "dive/.build/index.tsx is missing: run `npm ci && npm run bundle` in dive/"
                )
            return
        for source, wheel_path in FILES.items():
            target = wheel_path if self.target_name == "wheel" else source
            build_data["force_include"][str(root / source)] = target
