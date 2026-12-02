"""Shim: the code is src/cdc_flight/deploy/deploy_notifier.py. This checkout's src/ goes first on the
path, so the checkout's own code runs whatever cdc_flight the environment has installed."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cdc_flight.deploy.deploy_notifier import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
