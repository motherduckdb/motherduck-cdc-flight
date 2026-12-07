"""The `invalid` cell kind (core.adapter): a value the source can't represent exactly.

- the type: only the closed code set, carried as the cell's text, never source bytes;
- the encoder never encodes one;
- in an excluded column the spool stores it as EXCLUDED, redacted like any excluded value, so the
  chunks (frames, digests, charged bytes) equal those of the same stream with any value there,
  in new and old images alike.
"""

from dataclasses import asdict

import pytest
from test_mysql1_protocol import SENTINEL, feed, neutral_stream, spool

from cdc_flight.core import adapter as a
from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import mysql1 as m1


@pytest.mark.parametrize("code", a.INVALID_CODES)
def test_an_invalid_cell_carries_one_of_the_codes(code):
    assert a.Cell("invalid", code).value == code


@pytest.mark.parametrize(
    "value", [None, "", "0000-00-00", "ZERO_DATE", b"zero_date", "unsupported_type"]
)
def test_an_invalid_cell_refuses_anything_but_a_code(value):
    with pytest.raises(ValueError):
        a.Cell("invalid", value)


def test_the_code_set_is_closed():
    assert a.INVALID_CODES == ("zero_date", "undecodable_text")


@pytest.mark.parametrize("image", ["old", "new"])
def test_the_encoder_never_encodes_an_invalid_cell(image):
    cells = (a.Cell("value", "1"), a.Cell("invalid", "zero_date"))
    change = (
        a.Change("insert", 7, None, cells, "none")
        if image == "new"
        else a.Change("delete", 7, cells, None, "full")
    )
    with pytest.raises(ValueError, match="never encoded"):
        m1.encode_change(change, "f")


def _with_invalid(messages, code):
    """The stream with relation 7's excluded `ssn` (index 1) invalid wherever it held SENTINEL."""

    def swap(cells):
        if cells is None:
            return None
        return tuple(
            a.Cell("invalid", code) if c.value == SENTINEL and i == 1 else c
            for i, c in enumerate(cells)
        )

    out = []
    for m in messages:
        if isinstance(m, a.Change) and m.relation_id == 7:
            m = a.Change(m.op, m.relation_id, swap(m.old), swap(m.new), m.old_kind)
        out.append(m)
    return out


def _chunks(messages):
    return [
        (asdict(c) | {"table": c.table.to_pylist()})
        for c in feed(spool(), messages)
        if isinstance(c, f2.Chunk)
    ]


@pytest.mark.parametrize("code", a.INVALID_CODES)
def test_an_excluded_invalid_cell_stores_as_any_excluded_value(code):
    stream = neutral_stream()
    swapped = _with_invalid(stream, code)
    # The swap hits an insert's new image and an update's old and new images.
    assert sum(m != s for m, s in zip(stream, swapped)) == 2
    expected = _chunks(stream)
    assert expected and _chunks(swapped) == expected
