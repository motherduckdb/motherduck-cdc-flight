# Releases a deploy tool can work with

A Flight installs one release of the package (its pin). A deploy tool may be newer than that
release, so what it needs to know about the release is data, not the tool's own code.

The tools don't read the manifests yet: an installed tool still deploys only its own release
(`deploy/origin.py`).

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
`levels`, `log_readers` and `actions`.

`deploy/manifest.py` generates it from code; `scripts/release_manifest.py` writes it, and checks
it against a checkout of the tag, or an installed wheel plus the tag's `flights/actions.json`.
A committed manifest is never edited by hand; a new key is regenerated from the release's tag.
The release workflow refuses to publish a wheel that its manifest doesn't describe.

## Tiers

`deploy/support.py` lists, per release, whether the tool may deploy it (`DEPLOY`, its own release
included) or only inspect it and upgrade from it (`RECOGNISED`). A release in neither is unknown
to the tool. Retiring a release family moves its rows to `RECOGNISED` and cuts its manifests down
to recognition records.
