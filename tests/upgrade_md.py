"""A source's upgrade with its database writes on MotherDuck and its Flights faked.

The product writes `cdc_ops`, `cdc_deploy` and `cdc_internal` by name, so a test must not let
those names reach a shared organization: `Renamed` puts scratch names in every statement and
refuses one that still carries a real name."""

import re

from cdc_flight.core.log.retention_common import TABLES as LOG_TABLES
from cdc_flight.core.ops import releases
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import deploy_store

REAL = ("cdc_ops", "cdc_deploy", "cdc_internal")
# A parameter that names one of REAL (a JSON record that only mentions one is data).
A_NAME = re.compile(rf"(md:)?({'|'.join(REAL)})([.?/].*)?", re.I | re.S)
# What Renamed refused. The product's best-effort writes swallow errors, so a test checks it.
REFUSED = []


class Renamed:
    """A DuckDB connection on which each of REAL is another database. Once `dead()` says the
    process is gone, nothing it tries reaches the database. `before`: (the start of a
    statement, what to run just before the first one that starts so)."""

    def __init__(self, con, names, dead=lambda: False):
        self.con, self.names, self.dead, self.before = con, names, dead, None
        self.words = re.compile(rf"\b({'|'.join(names)})\b", re.I)

    def execute(self, sql, params=None):
        if self.dead():
            raise ConnectionError("the process is gone")
        if self.before and sql.startswith(self.before[0]):
            (_, run), self.before = self.before, None
            run()
        sql = self.words.sub(lambda m: self.names[m[1].lower()], sql)
        if params is not None:
            params = self._value(params)
        left = [w for w in REAL if re.search(rf"\b{w}\b", sql, re.I)]
        if left or any(A_NAME.fullmatch(v) for v in _strings(params)):
            REFUSED.append(sql)
            raise AssertionError("a statement still names a real database")
        return self.con.execute(sql, params)

    def _value(self, value):
        if isinstance(value, (list, tuple)):
            return [self._value(v) for v in value]
        if isinstance(value, dict):
            return {self._value(k): self._value(v) for k, v in value.items()}
        if not isinstance(value, str):
            return value
        if value.startswith("md:"):
            return "md:" + self.names.get(value[3:], value[3:])
        return self.names.get(value, value)

    def cursor(self):
        return Renamed(self.con.cursor(), self.names, self.dead)


def _strings(value):
    if isinstance(value, dict):
        value = [*value, *value.values()]
    if isinstance(value, (list, tuple)):
        return [s for v in value for s in _strings(v)]
    return [value] if isinstance(value, str) else []


BASE = df.MD  # a test replaces df.MD with its own maker


class MD(BASE):
    """df.MD whose database calls are real and whose Flight calls go to a FakeMD. Every write
    goes through `_effect(name, call)`, where a test can fail it."""

    def __init__(self, con, fake):
        super().__init__(con)
        self.fake = fake

    def _effect(self, name, call):
        return call()

    def user_info(self):
        return self.fake.user_info()

    def flights(self, owner_only):
        return self.fake.flights(owner_only)

    def state(self, flight_id):
        return self.fake.state(flight_id)

    def grantees(self, flight_id):
        return self.fake.grantees(flight_id)

    def secret_names(self):
        return self.fake.secret_names()

    def runs(self, flight_id):
        return []  # nothing runs the old code

    def create(self, d):
        raise AssertionError("an upgrade creates no Flight")

    def update(self, flight_id, d, fields):
        return self._effect("update", lambda: self.fake.update(flight_id, d, fields))

    def store_deploy_file(self, *args):
        return self._effect("file", lambda: BASE.store_deploy_file(self, *args))

    def register(self, *args, **kwargs):
        return self._effect("registry", lambda: BASE.register(self, *args, **kwargs))

    def record_releases(self, *args, **kwargs):
        return self._effect("releases", lambda: BASE.record_releases(self, *args, **kwargs))

    def install_alerts_view(self, *args):
        return self._effect("view", lambda: BASE.install_alerts_view(self, *args))


def seed(con, fake, src, version, level):
    """What a deploy of `src` at `version` left in the databases, written by the deploy's own
    store and registry code into `con` (a Renamed one), from a FakeMD that ran that deploy."""
    md = BASE(con)
    deploy_store.Store(con).store(
        src.source, src.org, src.text, src.ca_files, "d", src.package, version, "owner"
    )
    con.execute("ATTACH IF NOT EXISTS 'md:cdc_internal' AS cdc_internal")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS cdc_internal.{src.source}")
    con.execute(LOG_TABLES["releases"].replace("{s}", f"cdc_internal.{src.source}."))
    for command in releases.STAMP:
        if command in releases.LOG_READERS:
            con.execute(
                f"INSERT INTO cdc_internal.{src.source}.releases (command, keyless_guard) "
                "VALUES (?, ?)",
                [command, level],
            )
    _, rows, _, _ = fake.registered[-1]
    assert md.register(src.source, rows, src.package, version, "owner", src.alerts) == "written"
