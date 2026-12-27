"""Whether a MotherDuck connection is the one an installation descriptor describes: the user,
the organization, the region and the two databases (dev-docs/installation.md). Only SELECTs
(doctor.read), and anything that can't be told apart is refused."""

import dataclasses

from cdc_flight.core.ops.doctor import read

# MD_ALL_DATABASES()'s type of a database that isn't a share or a catalog of another kind.
DATABASE_TYPE = "motherduck"


class IdentityError(Exception):
    """The connection isn't, or can't be shown to be, the installation the file describes."""


@dataclasses.dataclass(frozen=True)
class Identity:
    username: str
    org_id: str
    org_name: str
    region: str | None


def check(con, installation):
    """The connection's Identity, or IdentityError. No message repeats a value."""
    identity = _who(con)
    if identity.username != installation.owner:
        raise IdentityError("the connected user isn't the owner in the installation file")
    if identity.org_name != installation.org:
        raise IdentityError("the connected organization isn't the org in the installation file")
    if installation.region is not None and identity.region != installation.region:
        raise IdentityError(
            "the connected organization's region can't be read"
            if identity.region is None
            else "the connected organization's region isn't the region in the installation file"
        )
    for key in ("database", "ops_database"):
        _database(con, key, getattr(installation, key))
    return identity


def _who(con):
    rows = read(con, "SELECT * FROM md_user_info()")
    if len(rows) != 1:
        raise IdentityError("MotherDuck didn't report exactly one connected user")
    row = rows[0]
    values = {key: row.get(key) for key in ("username", "org_id", "org_name", "region")}
    if not all(values[key] for key in ("username", "org_id", "org_name")):
        raise IdentityError("MotherDuck didn't report the connected user and organization")
    values["org_id"] = str(values["org_id"])
    values["region"] = values["region"] or None
    return Identity(**values)


def _database(con, key, name):
    rows = read(con, "SELECT type FROM MD_ALL_DATABASES() WHERE lower(alias) = ?", [name])
    if not rows:
        raise IdentityError(f"the installation file's {key} isn't a database this user can see")
    if len(rows) > 1:
        raise IdentityError(f"more than one database is named as the installation file's {key}")
    if rows[0]["type"] != DATABASE_TYPE:
        raise IdentityError(f"the installation file's {key} is a share or another kind of database")
