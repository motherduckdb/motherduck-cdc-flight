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
    # The tier is relative to the tool's own version, which installed mode reads from whatever
    # the environment last installed: pinned, so this tests the tiers.
    monkeypatch.setattr(origin, "version", lambda: "1.0.0")
    found, _ = world.inventory(sources=("shop",))
    shop = found["shop"]
    assert shop.state == inv.inspection.PRESENT and shop.package == pin
    # Recognised: the saved file's settings are "not compared". Unknown or newer: it blocks, with
    # nothing to deploy. Neither is ever reported as clean.
    if pin == "0.5.3":
        assert inv.codes(shop) == [inv.si.NOT_COMPARED] and not shop.blocked
    else:
        assert inv.si.UNKNOWN_RELEASE in inv.codes(shop) and shop.blocked
        assert shop.desired is None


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


@pytest.mark.parametrize("pin", PINS)
def test_an_installed_deploy_of_such_a_pin_is_still_refused(tmp_path, monkeypatch, pin):
    path = inv.t.source_file(tmp_path, **{f'package = "{inv.t.SHA}"': f'package = "{pin}"'})
    monkeypatch.setattr(origin, "checkout_root", lambda: None)
    monkeypatch.setattr(origin, "installed_version", lambda: "1.0.0")
    md = inv.t.FakeMD()
    with pytest.raises(SystemExit, match=f'pins package = "{pin}"'):
        df.main([str(path)], md=md)
    assert md.calls == [] and md.flights_ == {}
