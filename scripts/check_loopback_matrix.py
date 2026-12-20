"""Loss matrix over real MoQT loopback (no relay), for the isal and swif coders, with checks.

    python scripts/check_loopback_matrix.py [--blocks 200] [--out docs/transfer-tests-A.md]

Runs scripts/loopback_fec.py once per (coder, --take, --drop) cell, parses its per-block rows
and checks, block by block, what each coder must do given the erased-symbol count `e` and the
repair-symbol count `r` the receiver actually got (so a real datagram loss on loopback only
moves a block to another case, it cannot fail a check):

  e == 0              recovered, both coders
  e > r               not recovered, both coders
  isal, e <= r        recovered (the code is MDS)
  swif, e <= r - 2    recovered in 100 % of the blocks
  swif, e in {r-1, r} tallied, not asserted (non-MDS: it can fail on a singular system)

and across a cell: blocks where swif failed although e <= r (isal would have recovered them)
stay below 1 % of the cell. Three in-process checks follow (no transport): the non-MDS
success rate on real blocks, the codec-mismatch refusal, and the default coder.

Loss in loopback_fec.py is chosen at the receiver (`--drop`), the decode is real. Exit status 0
when every check holds. Needs certs/ (README) and the aiomoqt submodule.
"""
import argparse
import os
import random
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

ROW = re.compile(r"^\s+(\d+)\s+(RECOVERED|FAILED)\s+(\d+)\s+(\d+)\s+(\d+)\s*$")
TAKES = (0, 1, 2, 3)
DROPS = (0, 1, 2, 3, 4)


def available(name: str) -> bool:
    from fecmoq.codec import Coder
    try:
        Coder(2, 1, name).encode([b"a", b"b"])
        return True
    except (RuntimeError, ImportError, OSError):
        return False


def run_cell(coder: str, take: int, drop: int, port: int, a) -> list[tuple[int, bool, int, int, int]]:
    env = dict(os.environ, FECMOQ_CODER=coder)
    cmd = [sys.executable, "scripts/loopback_fec.py", "--port", str(port), "--blocks", str(a.blocks),
           "--take", str(take), "--drop", str(drop), "--seed", str(a.seed), "--gap", str(a.gap)]
    p = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    rows = []
    for line in p.stdout.splitlines():
        m = ROW.match(line)
        if m:
            b, res, lo, er, rx = m.groups()
            rows.append((int(b), res == "RECOVERED", int(lo), int(er), int(rx)))
    if len(rows) != a.blocks:
        raise RuntimeError(f"{coder} take={take} drop={drop}: {len(rows)} rows of {a.blocks}\n"
                           f"{p.stdout[-800:]}\n{p.stderr[-800:]}")
    return rows


def check_cell(coder: str, take: int, drop: int, rows, fails: list[str]) -> dict:
    tight = tight_ok = 0
    swif_miss = 0
    for b, ok, _lo, e, r in rows:
        tag = f"{coder} take={take} drop={drop} block {b} (e={e}, r={r})"
        if e == 0 and not ok:
            fails.append(f"{tag}: nothing erased but not recovered")
        elif e > r and ok:
            fails.append(f"{tag}: recovered with fewer repair than erased symbols")
        elif coder == "isal" and e <= r and not ok:
            fails.append(f"{tag}: isal must recover when e <= r")
        elif coder == "swif" and e <= r - 2 and not ok:
            fails.append(f"{tag}: swif must recover when e <= r - 2")
        if coder == "swif" and 0 < e <= r:
            swif_miss += (not ok)
            if e >= r - 1:
                tight += 1
                tight_ok += ok
    if swif_miss > 0.01 * len(rows):
        fails.append(f"swif take={take} drop={drop}: {swif_miss} blocks failed with e <= r "
                     f"(over 1 % of {len(rows)})")
    n_ok = sum(ok for _b, ok, *_ in rows)
    return {"ok": n_ok, "n": len(rows), "e": sum(r[3] for r in rows) / len(rows),
            "r": sum(r[4] for r in rows) / len(rows), "tight": tight, "tight_ok": tight_ok,
            "swif_miss": swif_miss}


def nonmds_stat(trials: int, rng: random.Random) -> list[tuple[int, int, int]]:
    """Real blocks, exactly e / e+1 / e+2 repair symbols (keys 0..), in-process: success counts."""
    from fecmoq.codec import Coder
    from fecmoq.moq import make_block
    from fecmoq.symbols import SPAN, erased_symbols, layout_block, to_symbols
    out = {0: 0, 1: 0, 2: 0}
    done = 0
    for t in range(trials):
        objs = make_block(1000 + t, 0, 12)
        sizes = [len(o) for o in objs]
        lay = layout_block(sizes, SPAN)
        lost = rng.sample(range(len(sizes)), rng.randint(1, 3))
        er = set(erased_symbols(lay, lost))
        e = len(er)
        if e == 0 or lay.k + e + 2 > 256:
            continue
        syms = to_symbols(lay, objs)
        rep = Coder(lay.k, e + 2, "swif").encode(syms)
        base = {i: s for i, s in enumerate(syms) if i not in er}
        for extra in (0, 1, 2):
            av = dict(base)
            av.update({lay.k + j: rep[j] for j in range(e + extra)})
            out[extra] += Coder(lay.k, 0, "swif").decode(av) == syms
        done += 1
    return [(extra, out[extra], done) for extra in (0, 1, 2)]


def mismatch_check() -> str | None:
    from fecmoq.wire import pack_repair, unpack_repair
    p = pack_repair([1000], b"x" * 1100, codec="swif")
    try:
        unpack_repair(p, expect="isal")
    except ValueError as e:
        return None if "FECMOQ_CODER" in str(e) else f"wrong error text: {e}"
    return "swif object accepted by an isal receiver"


def default_check() -> str | None:
    saved = os.environ.pop("FECMOQ_CODER", None)
    try:
        from fecmoq.codec import default_backend
        return None if default_backend() == "isal" else f"default backend is {default_backend()}"
    finally:
        if saved is not None:
            os.environ["FECMOQ_CODER"] = saved


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--blocks", type=int, default=200)
    ap.add_argument("--gap", type=float, default=0.05)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--jobs", type=int, default=4, help="cells run in parallel (own port each)")
    ap.add_argument("--trials", type=int, default=1000, help="in-process non-MDS trials")
    ap.add_argument("--base-port", type=int, default=4500)
    ap.add_argument("--out", default="", help="write the markdown tables here")
    a = ap.parse_args()

    coders = [c for c in ("isal", "swif") if available(c)]
    if "swif" not in coders:
        print("swif shim not available: make -C native all", file=sys.stderr)
        return 2
    cells = [(c, t, d) for c in coders for t in TAKES for d in DROPS]
    fails: list[str] = []
    res: dict = {}
    with ThreadPoolExecutor(a.jobs) as ex:
        futs = {cell: ex.submit(run_cell, *cell, a.base_port + i, a) for i, cell in enumerate(cells)}
        for cell, f in futs.items():
            res[cell] = check_cell(*cell, f.result(), fails)

    md = ["## Part A: loopback matrix", "",
          f"`--blocks {a.blocks} --gap {a.gap} --seed {a.seed}`, 12 objects per block, rungs 3 x 15 %. "
          "Cell = blocks recovered / blocks, with mean erased symbols `e` and mean repair symbols "
          "received `r`.", ""]
    for c in coders:
        md += [f"### {c}", "", "| take \\ drop | " + " | ".join(str(d) for d in DROPS) + " |",
               "|---|" + "---|" * len(DROPS)]
        for t in TAKES:
            row = []
            for d in DROPS:
                x = res[(c, t, d)]
                row.append(f"{x['ok']}/{x['n']} (e {x['e']:.0f}, r {x['r']:.0f})")
            md.append(f"| {t} | " + " | ".join(row) + " |")
        md.append("")
    tight = sum(res[("swif", t, d)]["tight"] for t in TAKES for d in DROPS)
    tight_ok = sum(res[("swif", t, d)]["tight_ok"] for t in TAKES for d in DROPS)
    miss = sum(res[("swif", t, d)]["swif_miss"] for t in TAKES for d in DROPS)
    md += [f"swif blocks with e in {{r-1, r}} (non-asserted): {tight_ok}/{tight} recovered. "
           f"swif blocks that failed although e <= r: {miss} of "
           f"{a.blocks * len(TAKES) * len(DROPS)} (limit 1 % per cell).", ""]

    stat = nonmds_stat(a.trials, random.Random(11))
    md += ["### Non-MDS rate on real blocks, in-process (no transport)", "",
           "| repair symbols given | recovered |", "|---|---|"]
    for extra, ok, n in stat:
        md.append(f"| e + {extra} | {ok}/{n} ({100 * ok / n:.2f} %) |")
    md.append("")
    if stat[2][1] != stat[2][2]:
        fails.append(f"in-process: e+2 repair symbols recovered only {stat[2][1]}/{stat[2][2]}")
    if stat[0][1] < 0.985 * stat[0][2]:
        fails.append(f"in-process: exactly e repair symbols recovered only {stat[0][1]}/{stat[0][2]}")

    for name, fn in (("codec mismatch refused", mismatch_check), ("default coder is isal", default_check)):
        err = fn()
        md.append(f"- {name}: {'ok' if err is None else 'FAILED: ' + err}")
        if err:
            fails.append(f"{name}: {err}")
    md.append("")
    md.append(f"Checks: {'all passed' if not fails else f'{len(fails)} failed'}.")

    text = "\n".join(md) + "\n"
    print(text)
    if a.out:
        os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
        with open(a.out, "w") as fh:
            fh.write(text)
    for f in fails[:40]:
        print("FAIL:", f, file=sys.stderr)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
