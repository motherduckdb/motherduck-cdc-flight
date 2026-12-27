# The installation

An installation is a set of sources one owner runs in one MotherDuck organization, with one
operations database. This page describes what is built so far: the descriptor that selects it,
the identity check and the
[source inventory](design.md#source-inventory), which takes the selected sources and their override files. No
command reads them yet.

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
