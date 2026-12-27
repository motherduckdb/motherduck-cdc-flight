"""Which releases this deploy tool can work with (dev-docs/releases.md).

DEPLOY: it can create and update that release's Flights, from the release's manifest.
RECOGNISED: it can inspect it and upgrade from it, never deploy it.
A release that is neither in TIERS nor the tool's own is UNKNOWN. A release PR edits the
table; retiring a family moves its rows to RECOGNISED and cuts its manifests down to records.
"""

DEPLOY, RECOGNISED, UNKNOWN = "deploy", "recognised", "unknown"

TIERS = {
    "0.6.1": DEPLOY,
    "0.6.0": DEPLOY,
    "0.5.3": RECOGNISED,
}


def tier(release, own):
    """The tier of `release` for a tool whose own version is `own`."""
    if release == own:
        return DEPLOY
    return TIERS.get(release, UNKNOWN)
