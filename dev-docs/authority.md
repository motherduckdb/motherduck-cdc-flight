# Authority and budgets

Two data files record what each Flight may do, and `tests/test_authority.py` checks them
against the code. Neither is shipped in a Flight.

- **`flights/authority.json`**, per command:
  - the secrets it reads (as slots: the PostgreSQL DSN, the MotherDuck token, the runtime's
    Flight and run ids, config);
  - the PostgreSQL DDL and writes it can issue;
  - the MotherDuck databases and schemas it can create;
  - which Flights it can start, and where each target id comes from;
  - which Flights it can change: delete-source turns off the schedules of its deleted source's
    Flights (each checked by name and owner first), and deletes none;
  - what its credentials grant and what actually limits it.

  It also lists every **site** in the Flights' code that uses such authority. The test
  scans each command's reachable modules (every module its imports reach, function-level
  imports included) and fails on any site that isn't listed, or listed but gone. Every
  module in `src/cdc_flight` is either reachable by a command or listed, with its reason, as
  one no Flight imports (CLIs, test fixtures, prose). It also checks that a command's
  authority is the union of its sites, that the commands holding the PostgreSQL secret are
  the ones built with `--pg-ca` and the ones `deploy_flights.py` attaches the PostgreSQL
  secret to, and that trigger targets come only from declared
  `*_FLIGHT_ID` config, an owner `*_flight` setting, or the runtime's own id.
- **`flights/budgets.json`**: every runtime, size, wait and retry budget, with its scope,
  caps, overshoot rule, owner, enforcer and exhaustion behaviour. Each entry points at its
  value in the code, and the test fails if they differ. A hard budget names a test (or a doc,
  when PostgreSQL, MotherDuck or CI enforces it) showing what happens at exhaustion.

Credentials aren't narrowed yet: every Flight runs with its owner's MotherDuck token, and
the PostgreSQL role is whatever its secret holds. Adding a secret read, a DDL statement, a
trigger target or a budget means updating these files in the same PR.

## The Setup Flight

The Setup Flight (`setup`) is one per org, owner-only, with no schedule, no RUN grants and no
Flights secret. It's the one command that reaches part of the deploy package: its `check` creates
the source's "Preflight" Flight through `deploy_flights` (the deploy's own create step for that
Flight), and its `bootstrap` creates `cdc_ops`, `cdc_deploy`, the `cdc_ops` share and the empty
operations Dive through `deploy_dive`. That brings PostgreSQL modules into its reach that it never
runs, so the scan holds it to these rules instead of the non-source commands':

- **No PostgreSQL credentials.** Its authority names no `pg_dsn` or `ssh_key`, its config declares no
  DSN variable, and its stub bakes no OWNER, so no secret is attached to it. Its one PostgreSQL I/O
  is `reach`'s probe (connect kind `tls_probe`): a TCP connection, PostgreSQL's SSLRequest and a
  verify-full TLS handshake, then close. No driver, no startup message, no login.
- **Pinned reach.** The TLS modules and the driver modules it reaches are pinned, with a reason
  each (`SETUP_TLS_MODULES`, `SETUP_DRIVER_MODULES` in `tests/test_authority.py`), as equality
  both ways: a new one fails, and a dropped one needs the edit. Every PostgreSQL site in its reach is
  `not_executed` for it with a reason, except the probe, and a test checks that over
  `authority.json`. Another test runs every action with every PostgreSQL driver's connect patched
  to raise.
- **Computed imports.** `deploy_flights` and `build_flight` import an action command's `Owner`
  module by name, from `build_flight.ACTION_COMMANDS`. Those three sites are pinned by module,
  function and the argument's exact shape (`f"cdc_flight.{ACTION_COMMANDS[<name>]}"`). Every
  `ACTION_COMMANDS` module joins the reach of a command that reaches one of them, so a new entry
  is scanned automatically. Any other computed import fails as before.
- **The rebuild queue.** For a source that uses it, `start` creates the source's mirror database, writes
  its rebuild requests there, and reads the log database for the release levels and the table registry.
- **What it changes.** It creates databases, a share, a Dive and the Preflight Flight, updates the
  Preflight Flight, runs it (a trigger to a Flight it created itself, source `created`), and
  `discard` deletes it. Each Flight it changes is checked by name and owner first.
