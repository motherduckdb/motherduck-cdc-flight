"""The distribution's name and home: the one place they're spelled in src/.

Everything that installs, checks or reports the package uses these: the Flight stub's
requirements line and its install check (deploy/build_flight.py), installed mode
(deploy/origin.py), and the runtime's own version lookups (bootstrap.py, run_logs.py).
Each release is self-consistent: its stubs install and check the name it was published under.
tests/test_distribution_name.py keeps every other file in src/ from spelling either name.
"""

NAME = "motherduck-cdc-flight"
# The name releases up to FORMER_UNTIL were published under (PyPI has no renames): a pin to
# one of them installs, and deploys with, that name.
FORMER_NAME = "motherduck-pg-cdc-flight"
FORMER_UNTIL = (0, 3, 0)
# The repository a commit pin installs from, as (scheme, host, path).
REPOSITORY = ("https", "github.com", "/motherduckdb/motherduck-cdc-flight")


def name_of(version):
    """The distribution a release X.Y.Z or X.Y.ZrcN was published under."""
    major, minor, patch = (int(part) for part in version.split("rc")[0].split("."))
    return FORMER_NAME if (major, minor, patch) <= FORMER_UNTIL else NAME
