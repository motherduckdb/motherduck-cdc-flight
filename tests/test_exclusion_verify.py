"""The strict attnum check (exclusion.verify): every DDL sequence of the design and its
review, against a table [1 id, 2 a, 3 ssn] with ssn (attnum 3) excluded."""

import pytest

from cdc_flight.core.apply.exclusion import UNVERIFIED, Baseline, Exclusion, verify

TEXT = 25
START = Exclusion(
    frozenset({"ssn"}), frozenset({3}), Baseline((1, 2, 3), ("id", "a", "ssn"), (TEXT,) * 3, 3)
)
KEYS = ("id",)


def run(live, relnatts, exclusion=START):
    relation = [(name, typ) for _, name, typ in live]
    return verify(exclusion, relation, (live, relnatts), KEYS)


def cols(*pairs):
    return [(attnum, name, TEXT) for attnum, name in pairs]


def test_no_change_keeps_the_set():
    v = run(cols((1, "id"), (2, "a"), (3, "ssn")), 3)
    assert v.excluded == {"ssn"} and v.exclusion is None and v.reason is None


def test_an_added_column_is_accepted_and_moves_the_baseline():
    v = run(cols((1, "id"), (2, "a"), (3, "ssn"), (4, "b")), 4)
    assert v.excluded == {"ssn"} and v.exclusion.baseline.relnatts == 4 and v.reason == "verified"


def test_dropping_the_excluded_column_then_re_adding_it_stays_excluded():
    dropped = run(cols((1, "id"), (2, "a")), 3)
    assert dropped.excluded == frozenset() and dropped.reason == "verified"
    readded = run(cols((1, "id"), (2, "a"), (4, "ssn")), 4, dropped.exclusion)
    assert readded.excluded == {"ssn"} and readded.exclusion.attnums == {4}


@pytest.mark.parametrize(
    "live,relnatts",
    [
        # RENAME ssn TO ssn_old; ADD ssn (rename out of the way, then re-add)
        (cols((1, "id"), (2, "a"), (3, "ssn_old"), (4, "ssn")), 4),
        # RENAME ssn TO tmp; RENAME a TO ssn; RENAME tmp TO a (a swap)
        (cols((1, "id"), (2, "ssn"), (3, "a")), 3),
        # DROP a; RENAME ssn TO a; ADD ssn (identical names afterwards)
        (cols((1, "id"), (3, "a"), (4, "ssn")), 4),
        # RENAME a TO z; RENAME ssn TO a; DROP z (a pure drop on names)
        (cols((1, "id"), (3, "a")), 3),
        # RENAME ssn TO b (the excluded column renamed)
        (cols((1, "id"), (2, "a"), (3, "b")), 3),
    ],
)
def test_every_rename_of_an_excluded_column_fails_closed(live, relnatts):
    v = run(live, relnatts)
    assert v.reason == UNVERIFIED and v.exclusion is None
    assert v.excluded == {name for _, name, _ in live} - set(KEYS)  # every non-key column


def test_a_catalog_that_differs_from_the_relation_message_fails_closed():
    live = cols((1, "id"), (2, "a"), (3, "ssn"))
    v = verify(START, [("id", TEXT), ("a", TEXT)], (live, 3), KEYS)
    assert v.reason == UNVERIFIED and v.excluded == {"a"}


def test_the_known_residual_passes():
    """The shortest known leak under strict, run with the catalog read after the second DDL:
    the checks pass on the newer state (documented in limits.md; the DDL event trigger
    would close it). R1 [id, ssn, b] after RENAME ssn TO b; RENAME a TO ssn, then
    DROP ssn; RENAME b TO ssn; ADD b: catalog [1 id, 3 ssn, 4 b]."""
    v = run(cols((1, "id"), (3, "ssn"), (4, "b")), 4)
    assert v.reason != UNVERIFIED  # the residual: accepted
