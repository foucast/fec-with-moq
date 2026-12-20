"""Encode/decode time per block for each coder backend (zfec, isal, swif). No network.

    python scripts/bench_coders.py [--k 131] [--repair 0.45] [--runs 200]
"""
import argparse
import os
import random
import statistics as st
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from fecmoq.codec import Coder  # noqa: E402
from fecmoq.codec import IsalIncrementalEncoder  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--k", type=int, default=131)
p.add_argument("--repair", type=float, default=0.45)
p.add_argument("--sym", type=int, default=1100)
p.add_argument("--runs", type=int, default=200)
a = p.parse_args()
k, m = a.k, round(a.k * a.repair)
rng = random.Random(1)
src = [rng.randbytes(a.sym) for _ in range(k)]
print(f"k={k} m={m} symbol={a.sym}B block={k*a.sym/1024:.0f}KB, {a.runs} runs, p50 / p95 ms")


def t(fn):
    xs = []
    for _ in range(a.runs):
        s = time.perf_counter(); fn(); xs.append((time.perf_counter() - s) * 1e3)
    xs.sort()
    return f"{st.median(xs):7.3f} / {xs[int(.95 * len(xs))]:7.3f}"


def available(name: str) -> bool:
    try:
        Coder(2, 1, name).encode([b"a", b"b"])      # backends load their library lazily
        return True
    except (RuntimeError, ImportError, OSError) as e:   # library or shim missing
        print(f"  {name:5} skipped: {e}")
        return False


# zfec is optional (GPL-2+, not installed by default); swif needs `make -C native all`.
backends = [b for b in ("zfec", "isal", "swif") if available(b)]

for b in backends:
    rep = Coder(k, m, b).encode(src)
    avail = {i: s for i, s in enumerate(src) if i >= m}          # lose m source symbols
    avail.update({k + j: r for j, r in enumerate(rep)})          # worst case: all repair used
    # SWIF is not MDS: with exactly m repair symbols for m erasures the system is singular
    # about 0.4 % of the time. The loss pattern is fixed, so a failure would repeat in every
    # run and the timing would be of a failed decode: say so instead of timing it silently.
    ok = Coder(k, 0, b).decode(avail) == src
    note = "" if ok else "   (DECODE FAILED for this loss pattern: timing is of a failed decode)"
    print(f"  {b:5} encode {t(lambda: Coder(k, m, b).encode(src))}   "
          f"decode (m lost) {t(lambda: Coder(k, 0, b).decode(avail))}{note}")


def inc_last_step():
    e = IsalIncrementalEncoder(k, m, a.sym)
    for i in range(k - 1):
        e.add(i, src[i])
    s = time.perf_counter(); e.add(k - 1, src[k - 1]); e.repair()
    return (time.perf_counter() - s) * 1e3


if "isal" in backends:
    xs = sorted(inc_last_step() for _ in range(max(20, a.runs // 10)))
    print(f"  isal incremental: time after the LAST source symbol arrives  p50 {st.median(xs):.3f} ms")
if "swif" in backends:
    print("  swif  incremental: not benchmarked (FECMOQ_ENCODE=incremental is refused for swif; "
          "batch encode only). SWIF has no SIMD.")
