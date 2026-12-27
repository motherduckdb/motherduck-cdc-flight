"""Inspection in an installed tool, where a saved pin may have no full manifest (a recognised,
unknown or newer release): it answers, and only deploying refuses. A checkout never shows
this, since it describes every pin by its own code."""

import pytest
import test_source_inventory as inv

from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import manifest, origin

PINS = ["0.5.3", "0.0.1", "99.0.0"]  # recognised, unknown, newer


@pytest.fixture
def world(tmp_path):
    w = inv.World(tmp_path)
    yield w
    w.con.close()


@pytest.mark.parametrize("pin", PINS)
def test_the_inventory_reports_a_source_it_has_no_manifest_for(world, monkeypatch, pin):
    monkeypatch.setattr(inv, "PIN", pin)
    world.deploy("shop")
    monkeypatch.setattr(origin, "checkout_root", lambda: None)
    found, _ = world.inventory(sources=("shop",))
    shop = found["shop"]
    assert shop.state == inv.inspection.PRESENT and shop.package == pin
    assert shop.problems, "a release it can't render is never reported as clean"


@pytest.mark.parametrize("pin", PINS)
def test_listing_a_sources_commands_needs_no_manifest_and_rendering_still_refuses(
    tmp_path, monkeypatch, pin
):
    path = inv.t.source_file(tmp_path, **{f'package = "{inv.t.SHA}"': f'package = "{pin}"'})
    monkeypatch.setattr(origin, "checkout_root", lambda: None)
    src = df.load_source(path)
    assert "apply" in src.commands()
    with pytest.raises(manifest.UnknownRelease):
        df.desired(src, "preflight", {}, pin)
