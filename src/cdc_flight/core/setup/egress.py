"""MotherDuck's Flight egress addresses, per region: what a source's firewall admits.

Copied from MotherDuck's documentation (SOURCE) on CHECKED, for the release CHECKED_FOR. A
release re-checks it: tests/test_setup.py fails once pyproject's version (without its rcN)
differs from CHECKED_FOR, until a maintainer compares this table with that page and moves both.
The setup check also compares the address a server sees a Flight connect from with this table, as
a hint that it may be out of date. A region missing here gets the documentation link instead of addresses.
"""

import datetime

SOURCE = "https://motherduck.com/docs/concepts/compute/flights/#connecting-to-external-systems"
CHECKED = datetime.date(2026, 12, 16)
CHECKED_FOR = "0.5.2"

ADDRESSES = {
    "us-east-1": ("54.145.91.19", "32.195.40.107"),
    "us-west-2": ("54.214.239.87", "54.148.103.191"),
    "eu-central-1": ("3.124.118.210", "63.177.162.15"),
    "eu-west-1": ("54.77.125.86", "18.200.12.243"),
    "ap-northeast-1": ("35.73.139.124", "57.182.73.46"),
    "ap-southeast-2": ("54.66.229.129", "32.236.248.88"),
    "eastus": ("20.121.39.72", "20.121.39.73", "20.121.39.74", "20.121.39.75"),
    "uksouth": ("20.68.3.212", "20.68.3.213", "20.68.3.214", "20.68.3.215"),
}


def addresses(region):
    """The region's IPv4 addresses, or None when this release doesn't list the region."""
    return ADDRESSES.get(region)
