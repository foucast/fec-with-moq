import random

import pytest

from fecmoq.codec import Coder, SwifCoder, SwifIncrementalEncoder
from fecmoq.wire import pack_repair, repair_codec, repair_index, unpack_repair

SYM = 1100

try:
    from fecmoq._swif import swif_lib
    swif_lib()
    HAVE_SWIF = True
except Exception:
    HAVE_SWIF = False

pytestmark = pytest.mark.skipif(not HAVE_SWIF, reason="SWIF shim not available")


def _block(seed: int, k: int, n: int = SYM) -> list[bytes]:
    rng = random.Random(seed)
    return [rng.randbytes(n) for _ in range(k)]


def test_roundtrip_seeded_e_plus_two():
    rng = random.Random(20261219)
    for seed in range(200):
        k = rng.randint(2, 130)
        m = rng.randint(3, min(100, 256 - k))
        src = _block(seed, k)
        rep = Coder(k, m, "swif").encode(src)
        e = rng.randint(0, min(20, k, m - 2))
        missing = set(rng.sample(range(k), e))
        avail = {i: s for i, s in enumerate(src) if i not in missing}
        keep_rep = [j for j in range(m)]
        rng.shuffle(keep_rep)
        keep_rep = keep_rep[: min(m, e + 2 + rng.randint(0, 3))]
        for j in keep_rep:
            avail[k + j] = rep[j]
        out = Coder(k, 0, "swif").decode(avail)
        assert out == src


def test_swif_non_mds_statistics():
    rng = random.Random(3)
    k, m, n = 40, 16, 64
    exact_ok = 0
    plus_two_ok = 0
    trials = 1200
    for t in range(trials):
        src = _block(1000 + t, k, n)
        rep = SwifCoder(k, m).encode(src)
        e = rng.randint(1, 6)
        miss = set(rng.sample(range(k), e))
        exact = {i: s for i, s in enumerate(src) if i not in miss}
        exact.update({k + j: rep[j] for j in range(e)})
        if SwifCoder(k, 0).decode(exact) == src:
            exact_ok += 1
        plus = {i: s for i, s in enumerate(src) if i not in miss}
        plus.update({k + j: rep[j] for j in range(e + 2)})
        if SwifCoder(k, 0).decode(plus) == src:
            plus_two_ok += 1
    rate = exact_ok / trials
    assert 0.985 <= rate <= 1.0
    assert plus_two_ok == trials


def test_repair_symbol_independent_of_total():
    k = 60
    src = _block(1, k)
    small = SwifCoder(k, 10).encode(src)
    large = SwifCoder(k, 90).encode(src)
    assert small == large[:10]


def test_one_short_fails():
    k, m = 40, 12
    src = _block(2, k)
    rep = SwifCoder(k, m).encode(src)
    avail = {i: s for i, s in enumerate(src) if i >= 13}
    avail.update({k + j: r for j, r in enumerate(rep)})
    assert SwifCoder(k, 0).decode(avail) is None


def test_incremental_equals_batch_random_order():
    k, m, n = 77, 41, 333
    src = _block(8, k, n)
    inc = SwifIncrementalEncoder(k, m, n)
    for i in random.Random(9).sample(range(k), k):
        inc.add(i, src[i])
    assert inc.repair() == SwifCoder(k, m).encode(src)


def test_incremental_validation():
    inc = SwifIncrementalEncoder(4, 3, 5)
    with pytest.raises(ValueError):
        inc.repair()
    inc.add(0, b"\x00" * 5)
    with pytest.raises(ValueError):
        inc.add(0, b"\x01" * 5)
    with pytest.raises(ValueError):
        inc.add(4, b"\x00" * 5)
    with pytest.raises(ValueError):
        inc.add(1, b"\x00" * 4)


def test_swif_edge_cases():
    assert SwifCoder(1, 0).encode([b"x"]) == []
    assert SwifCoder(1, 1).decode({0: b"\x01"}) == [b"\x01"]
    src1 = _block(11, 5, 1)
    rep1 = SwifCoder(5, 5).encode(src1)
    got1 = SwifCoder(5, 0).decode({1: src1[1], 2: src1[2], 3: src1[3], 5: rep1[0], 6: rep1[1], 7: rep1[2], 8: rep1[3]})
    assert got1 == src1
    src2 = _block(12, 8, 1101)
    rep2 = SwifCoder(8, 6).encode(src2)
    got2 = SwifCoder(8, 0).decode({i: src2[i] for i in range(6)} | {8: rep2[0], 9: rep2[1], 10: rep2[2], 11: rep2[3]})
    assert got2 == src2
    with pytest.raises(ValueError):
        SwifCoder(8, 2).encode(src2[:-1] + [b"bad"])
    with pytest.raises(ValueError):
        SwifCoder(200, 57)


def test_wire_codec3_plain_and_indexed():
    p = pack_repair([1000, 2000], b"x" * SYM, codec="swif")
    assert p[0] == 3
    assert repair_codec(p) == "swif"
    assert unpack_repair(p, expect="swif")[0] == [1000, 2000]
    with pytest.raises(ValueError, match="FECMOQ_CODER"):
        unpack_repair(p, expect="isal")

    q = pack_repair([1000], b"y" * SYM, codec="swif", index=77)
    assert q[0] == (3 | 0x80)
    assert repair_codec(q) == "swif"
    assert repair_index(q) == 77
