"""The spool's PostgreSQL path is unchanged by the neutral message (C3 of 0.5.0's MySQL work).

tests/reference/spool2_ref.py is the spool as it was before it read the neutral message. Seeded
pgoutput streams, valid and with structure-aware faults, go through it and through today's spool,
in format 2 and in format 3 with exclusions: every chunk (its identity, digests, descriptors and
frames), every unit end, and every refusal (its type and text) must be the same."""

import importlib.util
import os
import random
from pathlib import Path

import pgstream
import pytest
from test_format2_protocol import SETTINGS, config

from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import format3 as f3
from cdc_flight.core.log.spool2 import Spool
from cdc_flight.sources.postgres.pgoutput import decode

N = int(os.getenv("CDC_TEST_SPOOL_NEUTRAL_STREAMS", "120"))
_spec = importlib.util.spec_from_file_location(
    "spool2_ref", Path(__file__).parent / "reference/spool2_ref.py"
)
spool2_ref = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(spool2_ref)


def run(spool_class, messages, generator, protocol, exclusions):
    binding = (f3.Binding if protocol == 3 else f2.Binding)("f2", SETTINGS, (("plpgsql", "1.0"),))
    units = (f3.UnitConfig if protocol == 3 else f2.UnitConfig)(max_commits=3, chunk_frames=4)
    out = []
    try:
        spool = spool_class(
            config(),
            dict(generator.key_columns),
            generator.HEARTBEAT,
            generator.marker,
            binding=binding,
            start_lsn=0,
            unit_config=units,
            clock=lambda: 0.0,
            protocol=protocol,
            exclusions=exclusions,
        )
        for wire in messages:
            out.extend(spool.feed_decoded(decode(wire), wire))
        out.extend(spool.close())
    except ValueError as exc:
        out.append((type(exc).__name__, str(exc)))
    return [(item, item.table.to_pylist()) if isinstance(item, f2.Chunk) else item for item in out]


@pytest.mark.parametrize("seed", range(N))
def test_the_postgres_path_builds_what_the_old_spool_built(seed):
    generator = pgstream.Generator(seed)
    rng = random.Random(seed)
    messages = generator.stream(rng.randint(1, 12))
    if seed % 3 == 0:
        messages = pgstream.mutate(messages, rng)
    for protocol in (2, 3):
        exclusions = None
        if protocol == 3 and rng.random() < 0.7:
            exclusions = {101: ("c1_1", "c2_3", "c1_5"), 102: ("c3_0",)}
        old = run(spool2_ref.Spool, messages, generator, protocol, exclusions)
        new = run(Spool, messages, generator, protocol, exclusions)
        assert new == old


def test_the_fixed_format3_stream_is_unchanged():
    """test_format3_protocol's stream, which covers every tuple shape, through both spools."""
    import test_format3_protocol as t

    out = []
    for spool_class in (spool2_ref.Spool, Spool):
        s = spool_class(
            config(),
            {101: ("id",), 102: ("id",)},
            900,
            "marker",
            binding=t.binding(),
            start_lsn=90,
            unit_config=f3.UnitConfig(max_commits=2, chunk_frames=3),
            clock=lambda: 0.0,
            protocol=3,
            exclusions={101: ("ssn", "note")},
        )
        items = []
        for wire in t.stream():
            items.extend(s.feed_decoded(decode(wire), wire))
        items.extend(s.close())
        out.append([(i, i.table.to_pylist()) if isinstance(i, f2.Chunk) else i for i in items])
    assert out[0] == out[1]


def test_the_postgres_spool_refuses_the_neutral_message_and_vice_versa():
    import test_format3_protocol as t

    s = Spool(config(), {101: ("id",)}, 900, "m", binding=t.binding(), start_lsn=0, protocol=3)
    with pytest.raises(ValueError, match="neutral message is mysql format 1's"):
        s.feed_message(None)
