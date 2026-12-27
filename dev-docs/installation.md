# The installation

An installation is a set of sources one owner runs in one MotherDuck organization, with one
operations database. This page describes what is built so far: the descriptor that selects it,
the identity check, the report of `cdc-flight-doctor --installation`, and the
[source inventory](design.md#source-inventory), which takes the selected sources and their override files and
which no command calls yet.

## The descriptor

An owner-local TOML file (`deploy/installation_file.py`). It selects; the source deploy files
stay the authority for how each source is deployed, and the source registry for its tables.

```toml
[installation]
org = "example"              # md_user_info()'s org_name
owner = "expected-owner"     # md_user_info()'s username
region = "us-east-1"         # optional
database = "cdc_internal"    # optional: the change-log database
ops_database = "cdc_ops"     # optional
sources = ["orders", "billing"]

[source.billing]             # optional: a file for a source with no stored revision
file = "billing.toml"

[setup]
mode = "inspect-only"
visibility = "owner"

[notifier]
mode = "managed"
file = "notifier.toml"

[dive]
mode = "managed"
title = "CDC operations"
share = "<existing share reference>"
```

- **Modes** of `[setup]`, `[notifier]` and `[dive]`: `absent` (there is none; no other key),
  `inspect-only` (report it, never change it) and `managed`. An omitted table says nothing
  about the component: it is never created, deleted or disabled.
- A managed notifier needs `file`; a managed Dive needs `title` and `share`.
- Relative paths are relative to the descriptor's directory.
- It holds secret names only. A line that looks like a credential is refused, comments
  included.
- An error names the key and never repeats a value. Source ids are the one exception.

## The identity check

`deploy/installation_identity.py`, SELECTs only. Refused: a user or organization other than
the descriptor's; a `region`, when given, that differs or can't be read; a `database` or
`ops_database` that is missing, whose name more than one database has, or that is a share. MotherDuck exposes no
database id, so a database dropped and created again under the same name is not told apart.

## The report

`cdc-flight-doctor --installation FILE` (`deploy/installation_doctor.py`; `doctor_cli` parses the
option and the command's entry point is in `deploy/`, since `core` doesn't import deploy code). The
envelope: `installation` (its version, 1), `observed` (org, org_id, region, user, as the connection
reports them), `checks`, `sources` (`source`, `state`, `checks`), `shared` (`component`, `mode`,
`state`, `checks`), `upgrades` (empty: nothing records an upgrade yet) and `unchecked`. A check is
`id`, `state`, `summary`, `next_step`, `kind`; `kind` comes from the check's id (`KINDS`,
`ALERT_KINDS`) and is null on `ok` and `note`. Exit codes are doctor's, over every check in the
report; the `unchecked` list of standing limits doesn't count. `--source`'s version 1 output is
separate and unchanged.

`shared`: Setup and the notifier, when `managed` or `inspect-only`, take their `state` and checks from
`setup_cli.inspect`/`problems` and `deploy_notifier.inspect`/`problems` (the notifier file is compared when
`file` is given); listed but `absent` is a `decision` problem. The Dive is `unchecked` until it has the same.

Its tests run on a connection that executes only single SELECTs naming an allowed `md_` function
(`tests/readonly_connection.py`), since a SELECT can start a Flight.
