"""Keyed add-table's not-in-the-publication refusal, byte for byte (D2 step 4f).

Pinned before its ALTER PUBLICATION text moves out of core into the adapter
(`capture_add_remedy`), so the move must keep the string. add_table runs for real up to that
refusal; the lease and the unit observation are stubbed, and the source reads are a fake
adapter's. No PostgreSQL or MotherDuck needed.
"""

from types import SimpleNamespace

import pytest

from cdc_flight.core.actions import membership
from cdc_flight.core.ops import releases
from cdc_flight.sources.postgres.adapter import PostgresAdapter


class Adapter:
    """The reads keyed add-table makes before the refusal; `captured` is False. Anything else
    (the remedy's text) is the PostgreSQL adapter's."""

    def __init__(self):
        self.real = PostgresAdapter()

    def resolve(self, session, namespace, name):
        return (7, "r", "d", True)

    def validate_table(self, session, name, found, **options):
        return {"oid": 7, "keys": ["id"]}

    def captured(self, session, capture_set, relation_id):
        return False

    def __getattr__(self, name):
        return getattr(self.real, name)


@pytest.fixture
def keyed_add(monkeypatch):
    monkeypatch.setattr(membership, "_unit_observation", lambda log, table: (None, None))
    monkeypatch.setattr(membership, "_leased", lambda log, action, wait: action("run"))
    monkeypatch.setattr(releases, "identity_default_from", lambda execute: None)

    def add(publication, table, writer):
        config = SimpleNamespace(heartbeat="public.pulse", heartbeat_writer=writer)
        log = SimpleNamespace(config=config, execute=None)
        return membership.add_table(log, None, "pg", publication, table, adapter=Adapter())

    return add


@pytest.mark.parametrize(
    "publication, table, writer, text",
    [
        (
            "cdc_pub",
            "shop.orders",
            "self",
            "not in the publication; ask the DBA to run: "
            'ALTER PUBLICATION "cdc_pub" ADD TABLE "shop"."orders";',
        ),
        (
            "My Pub",
            "sales.line_items",
            "external",
            "not in the publication; ask the DBA to run on the primary: "
            'ALTER PUBLICATION "My Pub" ADD TABLE "sales"."line_items";',
        ),
    ],
)
def test_a_keyed_add_outside_the_publication_names_the_dbas_statement(
    keyed_add, publication, table, writer, text
):
    result = keyed_add(publication, table, writer)
    assert (result.status, result.detail) == ("refused", text)
