"""First-time setup (docs/setup.md): the short form's answers, the Flight egress table, and the
generators a setup run hands a person (a source's server checklist and DBA script come from its
adapter, sources/<kind>/setup.py). Pure: no I/O, no network, no credentials. The Setup Flight
(a later release step) drives these; until then nothing in a Flight imports them."""
