"""Generate SWIF-specific vectors for web/fec-decoder tests.

Outputs:
  - coefficients from native/golden/swif_coefs.json
  - TinyMT32 raw uint32 outputs (16 values per seed)
  - block/repair vectors encoded with codec=swif
"""
import argparse
import base64
import ctypes
import json
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from fecmoq.codec import Coder  # noqa: E402
from fecmoq.synth import P_HI, P_LO, object_sizes, objects  # noqa: E402
from fecmoq.symbols import SPAN, layout_block, to_symbols  # noqa: E402
from fecmoq.wire import pack_repair  # noqa: E402

b64 = lambda b: base64.b64encode(bytes(b)).decode()  # noqa: E731
rng = random.Random(20261219)


def rung_slices(k: int, rung_fracs) -> list[range]:
    out, start = [], 0
    for f in rung_fracs:
        n = max(1, round(k * f))
        out.append(range(start, start + n))
        start += n
    return out


def make_block(seed: int, block: int, n_objects: int, gop: int = 0) -> list[bytes]:
    if not gop:
        rr = random.Random(seed * 1_000_003 + block)
        return objects(object_sizes(n_objects, rr), rr)
    out = []
    for i in range(n_objects):
        j = block * n_objects + i
        rr = random.Random(seed * 1_000_003 + 7_919 * j + 1)
        size = object_sizes(1, rr)[0] if j % gop == 0 else rr.randint(P_LO, P_HI)
        out.append(rr.randbytes(size))
    return out


class TinyMT32(ctypes.Structure):
    _fields_ = [
        ("status", ctypes.c_uint32 * 4),
        ("mat1", ctypes.c_uint32),
        ("mat2", ctypes.c_uint32),
        ("tmat", ctypes.c_uint32),
    ]


def _swif_lib(path: str | None):
    if path:
        return ctypes.CDLL(path)
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return ctypes.CDLL(os.path.join(here, "native", "libfecmoq_swif.so"))


def _tinymt_outputs(lib, seed: int, n: int = 16) -> list[int]:
    lib.tinymt32_init.argtypes = [ctypes.POINTER(TinyMT32), ctypes.c_uint32]
    lib.tinymt32_generate_uint32.argtypes = [ctypes.POINTER(TinyMT32)]
    lib.tinymt32_generate_uint32.restype = ctypes.c_uint32
    s = TinyMT32()
    lib.tinymt32_init(ctypes.byref(s), seed)
    return [int(lib.tinymt32_generate_uint32(ctypes.byref(s))) for _ in range(n)]


def block_case(name: str, objs: list[bytes], m: int) -> dict:
    sizes = [len(o) for o in objs]
    lay = layout_block(sizes, SPAN)
    syms = to_symbols(lay, objs)
    rep = Coder(lay.k, m, "swif").encode(syms)
    return {
        "name": name,
        "k": lay.k,
        "m": m,
        "sizes": sizes,
        "objects": [b64(o) for o in objs],
        "repair": [b64(r) for r in rep],
        "repair_objects": [b64(pack_repair(sizes, r, "swif", index=j)) for j, r in enumerate(rep)],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate SWIF vectors (coeffs, TinyMT32, blocks).")
    ap.add_argument("--coefs", default="native/golden/swif_coefs.json",
                    help="path to SWIF coefficient golden JSON")
    ap.add_argument("--swif-lib", default=None, help="path to libfecmoq_swif.so")
    args = ap.parse_args()

    with open(args.coefs, "r", encoding="utf-8") as f:
        coefs = json.load(f)

    lib = _swif_lib(args.swif_lib)
    seeds = [0, 1, 7, 255, 1000]
    tiny = [{"seed": s, "outputs": _tinymt_outputs(lib, s, 16)} for s in seeds]

    blocks = []
    for g in (0, 1):
        objs = make_block(7, g, 12)
        lay = layout_block([len(o) for o in objs], SPAN)
        m = rung_slices(lay.k, [0.15] * 3)[-1].stop
        blocks.append(block_case(f"arm-B block {g} seed 7", objs, m))
    sizes = [rng.randint(300, 2500) for _ in range(12)]
    objs = [bytes(rng.getrandbits(8) for _ in range(s)) for s in sizes]
    lay = layout_block([len(o) for o in objs], SPAN)
    blocks.append(block_case("random-12-objects", objs, rung_slices(lay.k, [0.15] * 3)[-1].stop))

    out = {
        "generator": "scripts/fec_swif_vectors.py",
        "codec": "swif",
        "coefficients": coefs,
        "tinymt32_raw": tiny,
        "blocks": blocks,
    }
    json.dump(out, sys.stdout, separators=(",", ":"))


if __name__ == "__main__":
    main()
