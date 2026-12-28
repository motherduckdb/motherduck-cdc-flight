"""A connection for code that must only read: it runs the statements it was given and refuses
every other before executing it, so a write, a Flight start, a registration or a bootstrap
can't run (a SELECT can start a Flight, so a statement's type proves nothing)."""

import re

import duckdb


class ReadOnlyConnection:
    def __init__(self, con, statements):
        self.con, self.statements = con, frozenset(statements)
        self.ran, self.refused = [], []

    def execute(self, sql, params=()):
        if sql not in self.statements:
            self.refused.append(sql)  # kept: the code under test may catch the exception
            raise AssertionError(f"not an expected read: {sql}")
        self.ran.append(sql)
        return self.con.execute(sql, params)


class ReadOnlyQueries(ReadOnlyConnection):
    """For code with many reads of its own: one SELECT at a time, whose every md_ function
    is one named here, and no query() or query_table() (they run text as SQL)."""

    MD = frozenset(
        (
            "md_user_info",
            "md_all_databases",
            "md_get_flight",
            "md_get_flight_version",
            "md_list_flights",
            "md_list_flight_grantees",
            "md_list_dives",
            "md_get_dive",
            "md_get_dive_version",
        )
    )

    def __init__(self, con):
        super().__init__(con, ())

    def cursor(self):
        return self  # the same guard: a journal reads over its own cursor

    def execute(self, sql, params=()):
        attach = re.fullmatch(r"""ATTACH IF NOT EXISTS 'md:(\w+)' AS "\1\"""", sql)
        if attach:  # nothing to do for an attached database; never forwarded to md:
            names = self.con.execute("SELECT database_name FROM duckdb_databases()").fetchall()
            if (attach[1],) in names:
                return None
        statements = duckdb.extract_statements(sql)
        allowed = (
            len(statements) == 1
            and statements[0].type == duckdb.StatementType.SELECT
            and {name.lower() for name in re.findall(r"(?i)\bmd_\w+", sql)} <= self.MD
            and not re.search(r"(?i)\bquery(_table)?\s*\(", sql)
        )
        if not allowed:
            self.refused.append(sql)
            raise AssertionError(f"not an expected read: {sql}")
        self.ran.append(sql)
        return self.con.execute(sql, params)
