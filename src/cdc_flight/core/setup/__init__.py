"""First-time setup (docs/setup.md): the short form's answers, the Flight egress table, and the
generators a setup run hands a person (a source's server checklist and DBA script come from its
adapter, sources/<kind>/setup.py). Those are pure: no I/O, no network, no credentials. The Setup
Flight (deploy/setup_flight.py) drives them: its owner-only store in cdc_deploy (store.py), the
redaction to cdc_ops (public.py) and its read actions (read_actions.py)."""
