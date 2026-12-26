"""Second MotherDuck client process for the concurrency probes; JSON in/out only.

The first stdin line names the store and the action. "takeover" and "pin" print one result
and exit. "session" then takes one {"sql": ...} per line and answers each with one line, so a
test can hold this client's transaction open while its own writes."""

import json
import os
import sys

import duckdb

from cdc_flight.store import Store, ident


def reply(value):
    print(json.dumps(value, default=str))
    sys.stdout.flush()


args = json.loads(sys.stdin.readline())
if not os.environ.get("MOTHERDUCK_TOKEN"):
    raise SystemExit("token required; interactive auth disabled")
con = duckdb.connect(args["address"])
try:
    con.execute(f"ATTACH IF NOT EXISTS 'md:{args['mirror']}' AS {ident(args['mirror'])}")
    store = Store(con, args["database"], args["mirror"])
    if args["action"] == "session":
        reply({"ok": True})
        for line in iter(sys.stdin.readline, ""):
            try:
                reply({"rows": store.sql(json.loads(line)["sql"]).fetchall()})
            except duckdb.Error as exc:
                reply({"error": type(exc).__name__, "message": str(exc)[:300]})
    else:
        try:
            if args["action"] == "takeover":
                store.acquire("apply", test_clock_offset_seconds=3600)
            elif args["action"] == "pin":
                store.pin("subprocess", 0)
            else:
                raise ValueError("unknown action")
        except Exception as exc:
            reply({"error": type(exc).__name__})
        else:
            reply({"ok": True})
finally:
    con.close()
# The probe has printed its result. Native threads can abort at interpreter teardown
# ("recursive_mutex lock failed", status -6), which would turn a completed probe into a
# failure, so skip teardown. A failure before the print still exits nonzero above.
os._exit(0)
