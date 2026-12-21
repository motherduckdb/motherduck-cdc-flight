"""Release version ordering, with no other imports: the setup CLI (which defers its own imports)
and resync-all's lanes (core.backfill.lanes) both compare a Flight's package version."""

import re

RELEASE = re.compile(r"(\d+)\.(\d+)\.(\d+)(?:rc(\d+))?")


def release_key(version):
    """An orderable key for a release, or None when `version` isn't X.Y.Z or X.Y.ZrcN."""
    m = RELEASE.fullmatch(version) if isinstance(version, str) else None
    if m is None:
        return None
    major, minor, patch, rc = m.groups()
    final = rc is None
    return int(major), int(minor), int(patch), final, int(rc or 0)
