# Releases a deploy tool can work with

A Flight installs one release of the package (its pin). A deploy tool may be newer than that
release, so what it needs to know about the release is data, not the tool's own code.

A source deploy takes its facts from `manifest.facts(pin)`: the release's committed manifest
when the tool is installed, else the running code (a checkout deploy is of the commit it has
checked out). An installed tool deploys the releases `deploy/support.py` lists as `DEPLOY`, and its own
(`deploy/origin.py`).

## What a deploy takes from the release

The Flights and their order, dependencies, config keys, Owner fields, bake settings and their
defaults, Flight Explainer charts, package extras, and the release levels it records
(`record_releases`). A setting the source file doesn't state stays unstated, so the release's
own default applies; a stated value is baked when it differs from that default; a setting or
value the release doesn't have is refused. The deploy tool's own code still computes the
values (the source type's spec), filtered to what the release has. The tool's version is not
in the plan digest; the rendered Flights are.

## The stub contract

Contract 1 is what every release since 0.3.1 ships: the `STUB` template in
`deploy/build_flight.py`, `cli.main` with its argv, and the bake lines that hand a source's
settings to the package before the run. The template is frozen. The set of bake lines grows from
release to release; each manifest says which settings its release accepts.
`tests/test_release_manifest.py` pins the template and every bake line
(`tests/fixtures/stub-contract-1.json`). Changing either is a new contract, never an edit of the
golden.

## The manifest

`src/cdc_flight/deploy/manifests/<version>/` holds `manifest.json` and, for a release that can be
deployed, its Flight Explainer charts.

| Key | Content |
| --- | --- |
| `version`, `stub_contract` | the release and the contract its stubs speak |
| `levels`, `log_readers` | the release level each command records (`core/ops/releases.py`) |
| `actions` | the sha256 of `flights/actions.json`, and each action Flight's action names with their required and optional inputs |
| `order`, `destructive`, `kinds`, `source_commands`, `extras` | the Flights, and which a source deploys |
| `commands` | per command: entry point, config keys, dependencies, owner fields, defaults (schedule, instance, run time), and each bake setting with the release's own default and what it accepts (`values`, the choices, or `range`, inclusive bounds) |

A recognition record (a release that can only be inspected and upgraded from) keeps `version`,
`levels`, `log_readers` and `actions`. For such a release the tool can't check the saved deploy
file's settings against the live Flights: the source inventory reports them as not compared.

`deploy/manifest.py` generates it from code; `scripts/release_manifest.py` writes it, and checks
it against a checkout of the tag, or an installed wheel plus the tag's `flights/actions.json`.
A committed manifest is never edited by hand; a new key is regenerated from the release's tag.
The release workflow refuses to publish a wheel that its manifest doesn't describe.

CI's `release-interface` job installs every other release the tool may deploy from the package
index and runs `tests/test_release_interface.py`: the published package matches its committed
manifest, and accepts each stub this code renders for it (the install check, the bake lines, the
arguments and the owner settings). No command's work runs, so this proves the interface and not
behaviour.
This code's own version is left out while it has no tag, since the release PR lists it before it
is published.

Inspecting a source never needs a manifest: listing its commands falls back to this code's
(what to look for), while rendering a Flight of a release without one refuses.

## Tiers

`deploy/support.py` lists, per release, whether the tool may deploy it (`DEPLOY`, its own release
included) or only inspect it and upgrade from it (`RECOGNISED`). A release in neither is unknown
to the tool. Retiring a release family moves its rows to `RECOGNISED` and cuts its manifests down
to recognition records.

## Upgrade transitions

`deploy/transitions.py` is what the installation upgrade may do (no command calls it yet). It upgrades to the
tool's own release only, from the releases in `ORIGINS`; anything else is refused, 0.5.3 included. `GATES`
lists what a source switches on at each release level, and which commands have to record it. When an upgrade
opens a gate, runs of the old code end first: backfill runs before the first write where the rebuild queue
opens, and apply, table-action and table-membership runs (and those backfill runs again) before the release records. The wait is 15 minutes,
after which the upgrade stops to be resumed. A release PR adds the previous release to `ORIGINS`, and a gate
when it raises the level.

