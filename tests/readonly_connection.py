"""A connection for code that must only read: it runs the statements it was given and refuses
every other before executing it, so a write, a Flight start, a registration or a bootstrap
can't run (a SELECT can start a Flight, so a statement's type proves nothing)."""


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
