# The installation

An installation is a set of sources one owner runs in one MotherDuck organization, with one
operations database. This page describes what is built so far: the descriptor that selects it,
the identity check, the report of `cdc-flight-doctor --installation`, and the
[source inventory](design.md#source-inventory), which takes the selected sources and their override files.
`cdc-flight-deploy upgrade` (`deploy/upgrade_cli.py`) previews, applies, resumes and abandons an upgrade, and
it and the doctor's report list the unfinished ones.

## The descriptor

An owner-local TOML file (`deploy/installation_file.py`). It selects; the source deploy files
stay the authority for how each source is deployed, and the source registry for its tables.

```toml
[installation]
org = "example"              # md_user_info()'s org_name
owner = "expected-owner"     # md_user_info()'s username
region = "us-east-1"         # optional
database = "cdc_internal"    # optional: the change-log database
ops_database = "cdc_ops"     # optional; sources need cdc_ops (their commands record there only)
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
- `[dive] remove_buttons = ["orders:delete-source"]` accepts that an upgrade removes those
  action buttons from the Dive; without it, planning the Dive blocks and names them.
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
`file` is given); listed but not found is a `decision` problem. The Dive takes its lines from
`deploy_dive.inspect`/`problems` (it needs `title` and `share`). Each source's checks end with
`source_inventory.problems` of its inventory, and `shared_problems` fills the envelope's top `checks`.

Its tests run on a connection that executes only single SELECTs naming an allowed `md_` function
(`tests/readonly_connection.py`), since a SELECT can start a Flight.

## The upgrade plan

`cdc-flight-deploy upgrade FILE [--json]` previews; there is no apply. It runs from an installed release
only, and its target is that release. `deploy/installation_plan.py` puts each component's planned step (`inspection.PlannedStep`, from that
component's own read-only planner) in one envelope. The approval digest covers the identity (org id,
region, user), the two database names, the target release, each shared component's mode and, per step,
its action, the content the tool would deploy, the live state before, ids, dependents, changes and the
inputs the step doesn't hold (the notifier file, Setup's visibility). The tool's own version is not an
input: a tool that renders the same bytes keeps the digest. Setup's and the notifier's steps come from the
adapters that apply them (`setup_adapter.planned`, `notifier_adapter.planned`); the missing operations tables
and columns are in the digest, a part's `notes` are only printed. A source step that updates is checked against
`deploy/transitions.py` (a recognised release keeps its plan with a note; any other unsupported one is blocked)
and names the gates it opens. There is a digest only when no step is
blocked or unknown; a `managed` component without a planner is unknown. The input is UTF-8 JSON with
sorted keys, no spaces and ASCII escapes, pinned by a golden; a change to it, or to what goes into it, is a new prefix
(now `u2:`), so digests of different releases are never compared.
Exit codes: 0 complete, 2 blocked, 3 unknown.
The recorded sources the file doesn't list are named and digested (a source registered after the review
changes it), and each shared step shows which of them depend on it. Sources are in the file's order, then Setup, the notifier and the Dive. A source's override file is
bound by its sha256. The envelope's `fingerprints` (also in the text) holds one short hash per step's part
of the input and one, `installation`, for the rest, so two plans show which part moved.

## The upgrade journal

`deploy/journal.py` keeps approved upgrades in the owner-only `cdc_deploy` database (tables `upgrades`,
`upgrade_events`, `upgrade_claims`; schema version 1, and a tool refuses another). It
never creates the database, and without one it creates nothing.

- An open upgrade's resources are never free to another upgrade.
- Clients share no clock. A claim row carries a heartbeat counter; the same upgrade's next process takes a
  claim that wasn't released only after watching it unchanged for 120 seconds, and a holder stops by itself
  120 seconds after its last renewal. Stored times are for a person and are never compared.
- DuckDB doesn't report every pair of writes to one row as a conflict (none for a delete against an update),
  so each transaction that changes claims first adds one to the upgrade row's `guard` column.

`deploy/upgrade_apply.py` carries an approved upgrade out over components: sources in the file's order, then
Setup, the notifier and the Dive, stopping at the first that can't. It refuses before creating any table a
plan that is blocked, unread, unlike the approved digest (or approved under another prefix), would create
something, has a source upgraded by hand (a recognised release), or has sources while
`ops_database` isn't `cdc_ops`. Every call a component makes on MotherDuck first checks the claim. An effect
an earlier attempt left open is watched for 5 minutes before anything is written. Resuming needs the
originally approved digest and compares no new one: each component proves what is left, or stops.
A Flight the upgrade has already recorded as written is never written again: if it reads as before (a schedule
switched off makes no new version), the run stops with a conflict. A schedule write that landed without being
recorded can't be told apart, and is carried out again on resume.

`deploy/upgrade_components.py` builds those components. `build()` plans and approves,
one component per part the plan updates, then plans again: it stops if an approval holds other content,
live state before or Setup columns than the plan showed, or if anything the digest covers moved meanwhile. `rebuild()` makes them again from the approvals the journal holds.
Where the upgrade opens a gate (`deploy/transitions.py`, from the approved release records), a source's
component waits for runs of the old code to end: of the gate's `before_first_write` Flights before anything is
written, and of the rest before the release records. A run still going after 15 minutes stops the upgrade.
