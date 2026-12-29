"""Both coder backends must satisfy the properties the protection ladder relies on."""
import ctypes
import ctypes.util
import os
import random

import pytest

from fecmoq.codec import Coder, IsalCoder, IsalIncrementalEncoder, SwifCoder, SwifIncrementalEncoder
from fecmoq.wire import CODEC_IDS, pack_repair, repair_codec, unpack_repair

try:
    ctypes.CDLL(ctypes.util.find_library("isal") or "libisal.so.2")
    HAVE_ISAL = True
except OSError:
    HAVE_ISAL = False
needs_isal = pytest.mark.skipif(not HAVE_ISAL, reason="ISA-L not installed")
try:
    from fecmoq._swif import swif_lib
    swif_lib()
    HAVE_SWIF = True
except Exception:
    HAVE_SWIF = False
needs_swif = pytest.mark.skipif(not HAVE_SWIF, reason="SWIF shim not available")
BACKENDS = [pytest.param("isal", marks=needs_isal), pytest.param("swif", marks=needs_swif)]
SYM = 1100


def _block(seed, k):
    rng = random.Random(seed)
    return [rng.randbytes(SYM) for _ in range(k)]


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("seed", range(15))
def test_any_k_of_n_decode(backend, seed):
    rng = random.Random(seed)
    k = rng.randint(10, 140)
    m = rng.randint(1, min(100, 256 - k))
    src = _block(seed, k)
    rep = Coder(k, m, backend).encode(src)
    allsyms = {i: s for i, s in enumerate(src)}
    allsyms.update({k + j: r for j, r in enumerate(rep)})
    keep = rng.sample(sorted(allsyms), k)              # any k of n, source or repair
    out = Coder(k, 0, backend).decode({i: allsyms[i] for i in keep})
    assert out == src


@pytest.mark.parametrize("backend", BACKENDS)
def test_repair_symbol_independent_of_total(backend):
    """The ladder's interchangeability: symbol j is the same whatever m the publisher chose."""
    k = 60
    src = _block(1, k)
    small = Coder(k, 10, backend).encode(src)
    large = Coder(k, 90, backend).encode(src)
    assert small == large[:10]


@pytest.mark.parametrize("backend", BACKENDS)
def test_one_short_fails(backend):
    k, m = 40, 12
    src = _block(2, k)
    rep = Coder(k, m, backend).encode(src)
    avail = {i: s for i, s in enumerate(src) if i >= 13}           # lose 13 source
    avail.update({k + j: r for j, r in enumerate(rep)})            # only 12 repair
    assert Coder(k, 0, backend).decode(avail) is None


@needs_isal
@needs_swif
def test_backends_differ_so_wire_must_say_which():
    k = 20
    src = _block(3, k)
    assert Coder(k, 5, "swif").encode(src) != Coder(k, 5, "isal").encode(src)


@needs_isal
def test_isal_incremental_matches_batch():
    k, m = 120, 54
    src = _block(4, k)
    inc = IsalIncrementalEncoder(k, m, SYM)
    for i in random.Random(5).sample(range(k), k):                 # any arrival order
        inc.add(i, src[i])
    assert inc.repair() == IsalCoder(k, m).encode(src)


@needs_swif
def test_swif_incremental_matches_batch():
    k, m = 90, 40
    src = _block(6, k)
    inc = SwifIncrementalEncoder(k, m, SYM)
    for i in random.Random(7).sample(range(k), k):
        inc.add(i, src[i])
    assert inc.repair() == SwifCoder(k, m).encode(src)


def test_wire_records_codec_and_rejects_mismatch():
    p = pack_repair([1000, 2000], b"x" * SYM, codec="isal")
    assert repair_codec(p) == "isal"
    assert unpack_repair(p, expect="isal")[0] == [1000, 2000]
    with pytest.raises(ValueError, match="FECMOQ_CODER"):
        unpack_repair(p, expect="swif")


@pytest.mark.parametrize("flag", [0, 0x80])
def test_codec_id_1_is_reserved_and_refused(flag):
    """Id 1 was zfec: an old object must not be decoded with another coder."""
    assert 1 not in CODEC_IDS.values()
    p = pack_repair([1000], b"y" * SYM, codec="isal", index=5 if flag else None)
    old = bytes([1 | flag]) + p[1:]
    for read in (repair_codec, unpack_repair, lambda q: unpack_repair(q, expect="isal")):
        with pytest.raises(ValueError, match=r"codec id 1 \(zfec\) is no longer supported"):
            read(old)


def test_removed_zfec_backend_names_the_coders_available(monkeypatch):
    with pytest.raises(ValueError, match="isal.*swif"):
        Coder(4, 2, "zfec")
    monkeypatch.setenv("FECMOQ_CODER", "zfec")
    with pytest.raises(ValueError, match="FECMOQ_CODER='zfec'.*isal.*swif"):
        Coder(4, 2)
