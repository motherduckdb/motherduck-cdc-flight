"""The source label's connection guard for PostgreSQL (core/ops/source_label.py has the rest).

`guard_from_connection` reads the effective connection values of a connected psycopg2
connection, as libpq resolved them (DSN, PG* environment, service file), into the core's
Guard. Split from the label module in the 0.5.0 module cleanup.
"""

import logging

# Guard and the three limits are what the guard below uses; the rest are v0.4.0's names at this
# path, before the label's core moved to core.ops.source_label (tests/test_v040_names.py).
from cdc_flight.core.ops.source_label import (  # noqa: F401
    DDL,
    DESCRIPTION_MAX,
    DESCRIPTION_RE,
    DOTTED_RE,
    IPV4_RE,
    LABEL_MAX,
    LABEL_RE,
    MIN_DNS_LABEL,
    MIN_TOKEN_VALUE,
    REFUSED_SUBSTRINGS,
    REFUSED_WORDS,
    SHOWN,
    TABLE,
    TOKEN_SPLIT,
    WITHHELD_MATCH,
    WITHHELD_UNREADABLE,
    Guard,
    LabelError,
    current,
    looks_like_connection,
    mirror_suggestion,
    publish,
    set_label,
    validate,
)

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.source_label")


def guard_from_connection(con):
    """From a connected psycopg2 connection; never raises (fails closed)."""
    try:
        info = con.info
        params = info.dsn_parameters  # every listed host, not only the connected one
        hosts = set()
        for key in ("host", "hostaddr"):
            hosts.update(h.strip() for h in (params.get(key) or "").split(","))
        hosts.add(info.host or "")
        hosts.discard("")
        if not hosts:
            return Guard(failed=True)
        substrings = [info.password or ""]
        for host in hosts:
            substrings.append(host)
            if not IPV4_RE.fullmatch(host) and not host.startswith("/"):
                substrings += [p for p in host.split(".") if len(p) >= MIN_DNS_LABEL]
        values = [info.user or params.get("user"), info.dbname or params.get("dbname")]
        if not all(values):
            return Guard(failed=True)
        tokens = [v for v in values if len(v) >= MIN_TOKEN_VALUE]
        return Guard(substrings, tokens)
    except Exception as exc:
        logger.warning("label guard unavailable (%s)", type(exc).__name__)
        return Guard(failed=True)
