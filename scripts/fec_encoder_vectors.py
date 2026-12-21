"""Golden vectors for the TypeScript encoder (web/fec-decoder/src/encoder.ts), from our Python ISA-L encoder.

    python scripts/fec_encoder_vectors.py > web/fec-decoder/test/encoder-vectors.json

Needs ISA-L (libisal). Each case is a block of objects laid out SPAN with its symbol size, and the
m repair symbols codec.Coder(k, m, "isal") makes of it (raw symbols, no wire header). Cases cover the
prototype's defaults (1100 B symbols, 12-object blocks, rungs 0.15 x 3) and the edges: k = 1, m = 0,
k + m = 256, 1-byte symbols, and blocks whose last symbol is zero-padded. Each case also carries those
symbols as wire.pack_repair packs them, plain (object id = repair index) and INDEXED (index j in the
payload), for the TS packRepairObject; two cases reach the header limits (255 objects, a 65535 B one).
"""
import argparse, base64, json, os, random, sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from fecmoq.codec import BACKENDS, Coder                           # noqa: E402
from fecmoq.moq import make_block, rung_slices                     # noqa: E402
from fecmoq.symbols import SPAN, layout_block, to_symbols          # noqa: E402
from fecmoq.wire import pack_repair                                # noqa: E402

b64 = lambda b: base64.b64encode(bytes(b)).decode()               # noqa: E731
rng = random.Random(20261124)
ap = argparse.ArgumentParser(description="Generate encoder vectors from Python coder backend.")
ap.add_argument("--codec", default="isal", choices=BACKENDS)
args = ap.parse_args()
CODEC = args.codec


def random_objects(sizes):
    return [bytes(rng.getrandbits(8) for _ in range(s)) for s in sizes]

def case(name, objs, m, symbol_size=1100):
    sizes = [len(o) for o in objs]
    lay = layout_block(sizes, SPAN, symbol_size)
    repair = Coder(lay.k, m, CODEC).encode(to_symbols(lay, objs))
    return {"name": name, "k": lay.k, "m": m, "symbol_size": symbol_size, "sizes": sizes,
            "padding": lay.padding_bytes, "objects": [b64(o) for o in objs], "repair": [b64(r) for r in repair],
            "packed": [b64(pack_repair(sizes, r, CODEC)) for r in repair],
            "packed_indexed": [b64(pack_repair(sizes, r, CODEC, index=j)) for j, r in enumerate(repair)]}


cases = []
objs = make_block(7, 0, 12)
k = layout_block([len(o) for o in objs], SPAN).k
cases.append(case("defaults: make_block seed 7, 12 objects, rungs 0.15x3", objs, rung_slices(k, [0.15] * 3)[-1].stop))
objs = random_objects([rng.randint(300, 2500) for _ in range(12)])
k = layout_block([len(o) for o in objs], SPAN).k
cases.append(case("12 random objects, rungs 0.15x3", objs, rung_slices(k, [0.15] * 3)[-1].stop))
cases.append(case("k=1 m=0", random_objects([1100]), 0))
cases.append(case("k=1 m=1 (one short object, padded)", random_objects([17]), 1))
cases.append(case("k=1 m=5", random_objects([1100]), 5))
cases.append(case("k=3 m=2, last symbol padded", random_objects([1100, 900, 1]), 2))
cases.append(case("k=4 m=4, symbol size 1", random_objects([1, 2, 1]), 4, 1))
cases.append(case("k=8 m=3, symbol size 1099", random_objects([1099 * 8]), 3, 1099))
cases.append(case("k=200 m=56 (k+m=256), symbol size 64", random_objects([64 * 200 - 5]), 56, 64))
cases.append(case("k=255 m=1, symbol size 16", random_objects([16 * 255]), 1, 16))
cases.append(case("255 objects (n_objects limit), symbol size 64", random_objects([rng.randint(1, 3) for _ in range(255)]), 2, 64))
cases.append(case("one 65535 B object (size limit), m=3", random_objects([65535]), 3))

json.dump({"generator": "scripts/fec_encoder_vectors.py", "codec": CODEC, "cases": cases}, sys.stdout,
          separators=(",", ":"))
