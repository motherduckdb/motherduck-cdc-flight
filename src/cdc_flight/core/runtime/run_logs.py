"""Run logs in MotherDuck: each run's structured log lines, written to `cdc_ops.run_logs`.

**On only when baked.** The setting is an owner setting: the deploy file's `[logs]`,
baked into each stub as `LOGS_DAYS = N` and `run_logs.bake(LOGS_DAYS)` before `main()`
(build_flight.py, like pg_ca and dropped_columns), never a Flight config key a runner
could override. Nothing baked (an older stub, a CLI run by hand) means off: nothing is
captured and nothing is written. A chained run (ingest starting apply, a backfill
re-trigger) runs its own stub, so it follows its own Flight's bake, never its caller's.

**What is captured** is a closed list of structured records, never stdout or stderr text:
- `event`: each `@flight-run` line (flightlog.emit), from its fields;
- `timing`: each `@flight-log timing` line;
- `note`: the fixed `@flight-log` notes (flightlog.note), from their fields;
- `warning`: WARNING and above on the `cdc_flight` loggers: the logger, the level, the
  message *template* (code, not data), the args kept only when they are numbers, bools
  or the name of an exception class (else "?"), and the exception's type name. Never
  the formatted message or a traceback;
- `result`: the run's outcome, from an allowlist of fields (`result_of`), never the
  printed result JSON;
- `meta`: the counts of dropped and redacted values.

Every string passes logredact before it is buffered. Exception messages, tracebacks and
print() output stay in the Flight's own run log, unchanged: the capture handler installs
a stderr handler that prints exactly what `logging.lastResort` printed, when the chain
had no handler of its own.

**The write** is one INSERT at the end of the run (`flush`), in its own best-effort
`Ops.report` after the status write, then the prune in the 00:00-01:00 UTC window. It
never fails or changes a run. A run killed before its `finally` writes no rows.
"""

import json
import logging
import os
import re
import sys
import threading
from datetime import datetime, timezone

from cdc_flight.core.runtime import distribution, logredact
from cdc_flight.ops_schema import RUN_LOGS

logger = logging.getLogger(
    "cdc_flight.run_logs"
)  # the pre-move name: run_logs persists fields.logger

DAYS_MIN, DAYS_MAX, DEFAULT_DAYS = 1, 30, 7
MAX_ROWS = 5000  # per run; past it rows are counted, not kept
FIELD_MAX = 256  # a longer string field becomes "<long:N>"
FIELDS_MAX = 4096  # a row's fields JSON
TABLE = "run_logs"

DDL = RUN_LOGS  # ops_schema: the bootstrap creates it with the other cdc_ops tables
# (column, SQL type) of each row's bound values, in DDL order (written_at is server time).
COLUMNS = (
    ("source_id", "VARCHAR"),
    ("command", "VARCHAR"),
    ("flight_id", "VARCHAR"),
    ("flight_run_id", "VARCHAR"),
    ("run_id", "VARCHAR"),
    ("seq", "INTEGER"),
    ("ts", "TIMESTAMPTZ"),
    ("kind", "VARCHAR"),
    ("node", "VARCHAR"),
    ("status", "VARCHAR"),
    ("level", "VARCHAR"),
    ("table_name", "VARCHAR"),
    ("slot", "VARCHAR"),
    ("epoch", "INTEGER"),
    ("mirror", "VARCHAR"),
    ("package_version", "VARCHAR"),
    ("fields", "VARCHAR"),
)
_TABLE_NAME = re.compile(r"[^.\s]+\.[^.\s]+")

_capture = None  # the active Capture; None means off


def check(days):
    """A baked value: an int from DAYS_MIN to DAYS_MAX (bools refused)."""
    if type(days) is not int or not DAYS_MIN <= days <= DAYS_MAX:
        raise ValueError(f"logs days must be an integer from {DAYS_MIN} to {DAYS_MAX}")
    return days


def bake(days, environ=None):
    """Called once by a stub built with logs on, before main(). Starts the capture.
    Never raises: a bad value leaves logs off (and says so on stderr through logging).
    Repeating the same value is a no-op; a different one keeps the first."""
    global _capture
    try:
        check(days)
        if _capture is not None:
            return _capture.days == days
        capture = Capture(days, os.environ if environ is None else environ)
        capture.install()
        _capture = capture
        return True
    except Exception as exc:
        logger.warning("run logs off (%s)", type(exc).__name__)
        return False


def active():
    return _capture


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _exception_names():
    names, stack = set(), [BaseException]
    while stack:
        cls = stack.pop()
        names.add(cls.__name__)
        try:
            stack.extend(cls.__subclasses__())
        except TypeError:  # type.__subclasses__ needs an instance
            pass
    return names


class _Stderr(logging.StreamHandler):
    """What logging.lastResort prints: WARNING and above, the message (and traceback),
    to whatever sys.stderr is at emit time."""

    def __init__(self):
        logging.Handler.__init__(self, logging.WARNING)
        self.setFormatter(logging.Formatter("%(message)s"))

    @property
    def stream(self):
        return sys.stderr

    @stream.setter
    def stream(self, _value):
        pass


class _Handler(logging.Handler):
    def __init__(self, capture):
        super().__init__(logging.WARNING)
        self.capture = capture

    def emit(self, record):
        self.capture.warning(record)

    def handleError(self, record):  # never print logging's own error report
        pass


class Capture:
    def __init__(self, days, environ):
        self.days = days
        self.redactor = logredact.Redactor.from_environ(environ)
        self.environ = environ
        self.exceptions = _exception_names()
        self.rows, self.dropped, self.redacted, self.redacted_names = [], 0, 0, 0
        self.lock = threading.Lock()
        self.handlers = []

    def install(self):
        """The capture handler on `cdc_flight`, plus a lastResort-equivalent stderr
        handler when the chain had no handler (else adding one would silence the
        warnings in the Flight's own log)."""
        root = logging.getLogger("cdc_flight")
        if not root.hasHandlers():
            self.handlers.append(_Stderr())
        self.handlers.append(_Handler(self))
        for handler in self.handlers:
            root.addHandler(handler)

    def uninstall(self):
        root = logging.getLogger("cdc_flight")
        for handler in self.handlers:
            root.removeHandler(handler)
        self.handlers = []

    # Values ------------------------------------------------------------------------

    def _text(self, value):
        text, secrets, names = self.redactor.text(value)
        self.redacted += secrets
        self.redacted_names += names
        return text

    def _value(self, value):
        if value is None or isinstance(value, (bool, int, float)):
            return value
        if isinstance(value, (list, tuple)):
            return [self._value(v) for v in value]
        text = self._text(value)
        return text if len(text) <= FIELD_MAX else f"<long:{len(text)}>"

    def _arg(self, value):
        if isinstance(value, (bool, int, float)):
            return value
        if isinstance(value, str):
            if value not in self.exceptions:
                # The bake runs before the package (and duckdb, psycopg2) is imported:
                # classes loaded since then are found by walking again.
                self.exceptions = _exception_names()
            if value in self.exceptions:
                return value
        return "?"

    # Records -----------------------------------------------------------------------

    def add(self, kind, *, node=None, status=None, level=None, fields=None, ts=None):
        """Buffer one record. Never raises. Callers emitting stdout call it under
        flightlog's lock, so the order matches the printed lines."""
        try:
            fields = {k: self._value(v) for k, v in (fields or {}).items() if v is not None}
            node = self._value(node) if node is not None else None
            status = self._value(status) if status is not None else None
            table = fields.get("table")
            if not isinstance(table, str):
                key = fields.get("key")
                table = key if isinstance(key, str) and _TABLE_NAME.fullmatch(key) else None
            fields.pop("ts", None)
            text = json.dumps(fields, sort_keys=True, default=str, separators=(",", ":"))
            if len(text) > FIELDS_MAX:
                text = json.dumps({"truncated": len(text)})
            with self.lock:
                if len(self.rows) >= MAX_ROWS:
                    self.dropped += 1
                    return
                self.rows.append(
                    dict(
                        ts=ts or _now(),
                        kind=kind,
                        node=node,
                        status=status,
                        level=level,
                        table_name=table,
                        fields=text,
                    )
                )
        except Exception:
            pass

    def warning(self, record):
        try:
            template = record.msg if isinstance(record.msg, str) else "<not a string>"
            args = record.args if isinstance(record.args, tuple) else (record.args,)
            fields = dict(
                logger=record.name,
                template=template,
                args=[self._arg(a) for a in args] if record.args else None,
                error_type=record.exc_info[0].__name__
                if record.exc_info and record.exc_info[0]
                else None,
            )
            self.add("warning", level=record.levelname, fields=fields)
        except Exception:
            pass

    def take(self, result=None):
        """The buffered rows plus the result and meta rows, emptying the buffer."""
        with self.lock:
            rows, self.rows = self.rows, []
            dropped, self.dropped = self.dropped, 0
        if result:
            self.add("result", status=result.get("status"), fields=result)
            with self.lock:
                rows += self.rows
                self.rows = []
        with self.lock:
            redacted, names = self.redacted, self.redacted_names
            self.redacted = self.redacted_names = 0
        if dropped or redacted or names:
            fields = dict(dropped=dropped, redacted=redacted, redacted_names=names)
            rows.append(
                dict(
                    ts=_now(),
                    kind="meta",
                    node=None,
                    status=None,
                    level=None,
                    table_name=None,
                    fields=json.dumps(fields, sort_keys=True, separators=(",", ":")),
                )
            )
        return rows


# Results ---------------------------------------------------------------------------

# The cli commands' `observed`/failure fields a result row keeps: statuses, exception
# type names, the failed node, counts, positions. Never a message or a detail.
RESULT_FIELDS = (
    "status",
    "error",
    "step",
    "transactions",
    "chunks",
    "duration_s",
    "events",
    "epoch",
    "generation",
    "table",
    "tables",
    "exit_code",
)
# An action Flight's envelope keeps only these, plus its refusal's kind.
ACTION_FIELDS = ("status", "action", "table", "dry_run", "exit_code")


def result_of(values, error=None, **extra):
    """A result row's fields from a dict, by RESULT_FIELDS; `error` defaults to the
    type of the exception in flight (inside a `finally`)."""
    out = {k: values.get(k) for k in RESULT_FIELDS if isinstance(values, dict) and k in values}
    out.update({k: v for k, v in extra.items() if k in RESULT_FIELDS})
    if error is None:
        exc = sys.exc_info()[1]
        if exc is not None and not isinstance(exc, SystemExit):
            error = type(exc).__name__
            out.setdefault("status", "failed")
        elif isinstance(exc, SystemExit) and "exit_code" not in out:
            out["exit_code"] = exc.code if isinstance(exc.code, int) else 1
    if error is not None:
        out["error"] = error
    return {k: v for k, v in out.items() if v is not None}


def action_result(out, exit_code=None, dry_run=None):
    """An action Flight's result row: its envelope by ACTION_FIELDS, and for a refusal
    only its kind (never the refusal's text, which may hold an exception's message)."""
    values = {
        k: out.get(k) for k in ACTION_FIELDS if isinstance(out, dict) and out.get(k) is not None
    }
    if dry_run is not None:
        values["dry_run"] = bool(dry_run)
    if exit_code is not None:
        values["exit_code"] = exit_code
    exc = sys.exc_info()[1]
    if exc is not None and not isinstance(exc, SystemExit):
        values.setdefault("status", "failed")
        values["error"] = type(exc).__name__
    if values.get("status") == "refused":
        values["refusal"] = "refused"
    return values


# The write -------------------------------------------------------------------------


def _package_version():
    try:
        import importlib.metadata

        return importlib.metadata.version(distribution.NAME)
    except Exception:
        return None


def flush(
    con,
    *,
    command,
    store,
    source_id,
    database,
    run_id=None,
    result=None,
    slot=None,
    epoch=None,
    mirror=None,
    remaining=None,
):
    """Write this run's rows (one INSERT), then prune in the window. Best effort: never
    raises; returns the Ops outcome, or None when logs are off. Its own Ops object, so
    the status report's outcome stays as it was. The tags are the run's own."""
    capture = _capture
    if capture is None:
        return None
    try:
        from cdc_flight.core.ops.ops import Ops, prune_window

        rows = capture.take(result)
        if not rows:
            return "empty"
        environ = capture.environ
        common = dict(
            source_id=source_id,
            command=command,
            flight_id=environ.get("MOTHERDUCK_FLIGHT_ID") or None,
            flight_run_id=environ.get("MOTHERDUCK_FLIGHT_RUN_ID") or None,
            run_id=run_id or environ.get("MOTHERDUCK_FLIGHT_RUN_ID") or None,
            slot=slot,
            epoch=epoch if type(epoch) is int else None,
            mirror=mirror,
            package_version=_package_version(),
        )
        for seq, row in enumerate(rows):
            row.update(common, seq=seq)
        ops = Ops(con, store, source_id, database)

        def write():
            selects = ",".join(f"unnest(CAST(? AS {t}[])) AS {c}" for c, t in COLUMNS)
            names = ",".join(c for c, _ in COLUMNS)
            ops.execute(
                f"INSERT INTO {{o}}{TABLE} ({names},written_at) "
                f"SELECT {names},current_timestamp FROM (SELECT {selects})",
                [[row[c] for row in rows] for c, _ in COLUMNS],
            )
            if prune_window():
                try:  # a separate statement after the INSERT: a conflict loses no rows
                    ops.execute(
                        f"DELETE FROM {{o}}{TABLE} WHERE source_id=? "
                        "AND written_at<current_timestamp-to_days(CAST(? AS INTEGER))",
                        [source_id, capture.days],
                    )
                except Exception as exc:  # the next run in the window prunes
                    logger.warning("run logs prune failed (%s)", type(exc).__name__)

        return ops.report(DDL, write, remaining)
    except Exception as exc:
        logger.warning("run logs write failed (%s)", type(exc).__name__)
        return f"failed:{type(exc).__name__}"


def _reset():
    """Tests only: turn logs off and remove the handlers."""
    global _capture
    if _capture is not None:
        _capture.uninstall()
    _capture = None
