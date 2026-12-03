"""The distribution's name and home: the one place they're spelled in src/.

Everything that installs, checks or reports the package uses these: the Flight stub's
requirements line and its install check (deploy/build_flight.py), installed mode
(deploy/origin.py), and the runtime's own version lookups (bootstrap.py, run_logs.py).
Each release is self-consistent: its stubs install and check the name it was published under.
tests/test_distribution_name.py keeps every other file in src/ from spelling the name.
"""

NAME = "motherduck-cdc-flight"
# The repository a commit pin installs from, as (scheme, host, path).
REPOSITORY = ("https", "github.com", "/motherduckdb/motherduck-cdc-flight")
