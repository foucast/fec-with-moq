"""The sizes of a TS publisher (packets per object, objects per block, symbol size): the defaults,
what wins over them, and a receiver that takes them from the catalog (fecmoq.ts, fecmoq.ts_moq)."""
import asyncio
import json
import os
import subprocess
import sys

import pytest

from fecmoq.moq import FetchSpec, ScheduleHistory, fetch_objects, track_objects
from fecmoq.symbols import SYMBOL_SIZE
from fecmoq.ts import TS_PACKET, TsReassembler, catalog_fec, catalog_json, source_sizes, split_ts
from fecmoq.ts_moq import TsSchedule
from fecmoq.wire import DATAGRAM_MAX_PAYLOAD, unpack_repair

from test_ts import synth_ts

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNGS = [0.15, 0.15, 0.15]

needs_1100 = pytest.mark.skipif(SYMBOL_SIZE != 1100, reason="FECMOQ_SYMBOL_SIZE is set")


def publish(data, packets, n, symbol):
    """The schedule of a datagram TS publisher with everything produced, and its catalog."""
    async def go():
        s = TsSchedule(block_objects=n, rung_fracs=RUNGS, nominal_rate_bps=6e6, pace=False,
                       packets_per_object=packets, symbol_size=symbol)
        s.load_file_objects(split_ts(data, per_object=packets))
        return s
    sch = asyncio.run(go())
    sch.last_out = len(sch.tb.blocks) - 1
    cat = catalog_json(source="src", rungs=RUNGS, block_objects=n, symbol_size=sch.symbol_size,
                       mux_rate=None, pcr_pid=0x100, object_stride=256)
    return sch, cat


def specs():
    return [FetchSpec(kind="source", source_mapping="object-datagram")] + \
        [FetchSpec(kind="repair", rung=r) for r in range(1, len(RUNGS) + 1)]


def receive(r, sch, cat=None, drop=(), catalog_after=0, fetch=False):
    """Feed r what the tracks send, without the source objects in `drop`; the catalog after
    `catalog_after` objects. FETCHes are answered from the publisher's own history."""
    out, t, n = [], 0.0, 0
    history = ScheduleHistory(sch, specs()[0], window_blocks=1000)
    for b in range(len(sch.tb.blocks)):
        for spec in specs():
            for g, o, _sg, payload, status in track_objects(sch, spec, b):
                if cat is not None and n == catalog_after:
                    r.configure(*catalog_fec(cat, "src"))
                n += 1
                t += 0.0005
                if status is not None:
                    r.end_of_group(g, o, t)
                elif spec.kind == "repair":
                    r.add_repair(g, o, payload, t)
                elif (g, o) not in drop:
                    r.add_source(g, o, payload, t)
                r.poll(t, out.append)
    while fetch and t < 100:
        t += 0.05
        r.poll(t, out.append)
        for g, o0, o1 in r.want_fetch():
            for x in history.fetch((g, o0), (g, o1 - 1)):
                r.add_source(x.group_id, x.object_id, bytes(x.payload), t, how="fetched")
    r.poll(1000.0, out.append, final=True)
    return b"".join(out)


@needs_1100
def test_defaults():
    assert source_sizes(True) == (5, 29, 940)
    assert source_sizes(False) == (7, 12, 1100)             # source on streams: as before


@needs_1100
@pytest.mark.parametrize("given, want", [
    (dict(ts_packets=4), (4, 29, 752)),
    (dict(objects=24), (5, 24, 940)),
    (dict(symbol_size=600), (5, 29, 600)),
    (dict(ts_packets=6, objects=24, symbol_size=1100), (6, 24, 1100)),
    # 6 packets: 1,128 B symbols would leave room for 11 objects only
    (dict(ts_packets=6), (6, 12, 1100)),
    (dict(ts_packets=6, objects=24), (6, 24, 1100)),
    (dict(ts_packets=6, objects=11), (6, 11, 1128)),
    (dict(symbol_size=1100), (5, 12, 1100)),
])
def test_explicit_settings_win(given, want):
    got = source_sizes(True, **given)
    assert got == want
    assert 2 + 2 * got[1] + got[2] <= DATAGRAM_MAX_PAYLOAD


def test_explicit_settings_win_on_streams():
    assert source_sizes(False, 5, 24, 900) == (5, 24, 900)


def test_an_environment_symbol_size_is_explicit(monkeypatch):
    from fecmoq.symbols import explicit_symbol_size
    monkeypatch.delenv("FECMOQ_SYMBOL_SIZE", raising=False)
    assert explicit_symbol_size() is None
    monkeypatch.setenv("FECMOQ_SYMBOL_SIZE", "1100")        # the default value, but set
    assert explicit_symbol_size() == 1100


def test_repair_and_fetch_answers_use_the_schedules_symbol_size():
    sch, _ = publish(synth_ts(groups=3, packets_per_group=400), 5, 29, 940)
    blk = sch.tb.blocks[0]
    assert len(blk.objects) == 29 and {len(x) for x in blk.objects[:-1]} == {940}
    assert sch.layout([len(x) for x in blk.objects]).k == 29     # one object, one symbol
    for spec in specs()[1:]:
        live = [(g, o, p) for b in range(len(sch.tb.blocks))
                for g, o, _sg, p, st in track_objects(sch, spec, b) if st is None]
        assert live and all(len(unpack_repair(p)[1]) == 940 for _g, _o, p in live)
        assert max(len(p) for _g, _o, p in live) <= DATAGRAM_MAX_PAYLOAD
        h = ScheduleHistory(sch, spec, window_blocks=1000)
        last = max(o for g, o, _p in live if g == 1)
        assert [(x.group_id, x.object_id, bytes(x.payload)) for x in h.fetch((1, 0), (1, last))] \
            == [x for x in live if x[0] == 1]


def test_symbols_served_from_a_schedule_with_its_own_size():
    from fecmoq.moq import BlockSchedule
    s = BlockSchedule(seed=7, n_blocks=2, n_objects=12, gap_s=0.2, symbol_size=940)
    s.last_out = 1
    for rung in (None, 1):
        got = fetch_objects(s, rung, 1, 0, 1, 0)
        assert got and {len(unpack_repair(p)[1]) for _g, _o, p in got} == {940}


# a burst of 3 in one block, single losses in others
DROP = {(0, 3), (0, 4), (0, 5), (1, 0), (2, 30)}


@pytest.mark.parametrize("sizes", [(5, 29, 940), (6, 24, 1100), (6, 12, 1100)])
@pytest.mark.parametrize("catalog_after", [0, 100])
def test_receiver_decodes_with_the_catalogs_sizes(sizes, catalog_after):
    # 940 B: today's default. 1,100 B: a publisher from before it. The same receiver, not told
    # anything else; the catalog may come after the first objects
    data = synth_ts(groups=3, packets_per_group=400)
    sch, cat = publish(data, *sizes)
    r = TsReassembler(None, window=0.5)
    assert receive(r, sch, cat, DROP, catalog_after) == data
    assert (r.n, r.symbol_size) == sizes[1:]
    assert r.stats["fec"] == len(DROP) and r.stats["lost"] == r.stats["repair_wrong_size"] == 0


def test_fetch_fills_what_repair_cannot_with_940_byte_symbols():
    data = synth_ts(groups=3, packets_per_group=400)
    sch, cat = publish(data, 5, 29, 940)
    # a burst that repair fills, and 20 of a block's 29: more than its repair
    drop = {(0, 3), (0, 4), (0, 5)} | {(1, o) for o in range(29, 49)}
    r = TsReassembler(None, window=0.05, fetch=True, fetch_wait=1.0)
    assert receive(r, sch, cat, drop, fetch=True) == data
    assert r.stats["fetched"] == 20 and r.stats["fec"] == 3 and r.stats["lost"] == 0


def test_receiver_without_a_catalog_takes_the_size_of_the_repair_symbols():
    data = synth_ts(groups=3, packets_per_group=400)
    sch, _ = publish(data, 5, 29, 940)
    r = TsReassembler(29, window=0.5)
    assert receive(r, sch, None, DROP) == data
    assert r.stats["fec"] == len(DROP)


def test_explicit_receiver_sizes_win_over_the_catalog():
    data = synth_ts(groups=3, packets_per_group=400)
    sch, cat = publish(data, 5, 29, 940)
    said = []
    r = TsReassembler(29, window=0.05, symbol_size=1100, log=said.append)
    assert receive(r, sch, cat, {(0, 3)}) != data
    assert (r.n, r.symbol_size) == (29, 1100)
    assert r.stats["repair_wrong_size"] and r.stats["fec"] == 0 and r.stats["lost"] == 1
    assert len(said) == 1 and "[940] B, expected 1100 B" in said[0]


def test_catalog_fec_refuses_what_is_no_catalog():
    _, cat = publish(synth_ts(groups=1), 5, 29, 940)
    assert catalog_fec(cat, "src") == (29, 940)
    d = json.loads(cat)
    del next(t for t in d["tracks"] if t["name"] == "src")["x-fec"]
    assert catalog_fec(json.dumps(d).encode(), "src") == (None, None)
    for bad in (b"", b"[]", b"\xff\xfe", b'{"tracks": []}', b'{"tracks": [3]}',
                b'{"tracks": [{"name": "src", "x-fec": {"symbolSize": "940"}}]}',
                b'{"tracks": [{"name": "src", "x-fec": {"blockObjects": 0}}]}'):
        with pytest.raises(ValueError):
            catalog_fec(bad, "src")


def test_the_overflow_check_uses_the_ts_symbol_size():
    with pytest.raises(ValueError, match="1128 B symbols"):
        publish(synth_ts(groups=1), 6, 12, 6 * TS_PACKET)


@needs_1100
@pytest.mark.parametrize("script, committed", [
    ("fec_vectors.py", "vectors.json"),
    ("fec_encoder_vectors.py", "encoder-vectors.json"),
    ("fec_catalog_vectors.py", "catalog-vectors.json"),
    ("fec_schedule_vectors.py", "schedule-vectors.json"),
])
def test_committed_vectors_of_the_other_sources_are_unchanged(script, committed):
    p = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", script)], capture_output=True,
                       env=dict(os.environ, FECMOQ_CODER="isal"), timeout=120, check=True)
    got = json.loads(p.stdout)
    with open(os.path.join(ROOT, "web", "fec-decoder", "test", committed)) as f:
        want = json.load(f)
    assert want and got.keys() >= want.keys()
    assert {k: got[k] for k in want} == want
