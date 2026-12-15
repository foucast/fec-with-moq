// The memory of the window a media FETCH is answered from, measured on FetchHistory itself: the
// bench's ring (B in fetch-bench.ts) was a prototype that keeps each datagram as produced, while
// FetchHistory keeps an object of its own with two BigInts per datagram. Each run, in a fresh process,
// fills a 30 s window at a 0.2 s gap (150 blocks) as the publisher feeds it, back to back: begin, the
// source, sourceOut, then the repair. It reports heap plus arrayBuffers for the whole process and for
// the window alone (after filling minus before), for FetchHistory (H) and the prototype ring (R) side by
// side, and checks H's median against the bench's 64 MB (plan 4.1, (3)). The figure is read once the
// gc has settled: three gc passes 100 ms apart, since the backing stores of freed ArrayBuffers are
// released after the gc and a reading right after one gc, as fetch-bench.ts takes it, still counts
// some of them (`oneGcMB`, kept to show the difference).
//
//   node bench/history-memory.ts [runs] [object kB]      # the driver (default 5 runs, 15 kB)
//   node --expose-gc bench/history-memory.ts --one H|R <object kB>

import { spawnSync } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { layoutBlock, SYMBOL_SIZE } from "fec-decoder/src/layout.ts";
import { repairTrackName, rungSlices } from "fec-decoder/src/schedule.ts";
import { FetchHistory, fetchWindowBlocks } from "../src/history.ts";
import { MediaBlocks } from "../src/media.ts";
import { blockDatagrams, rng, SOURCE_TRACK, type Datagram } from "../src/producer.ts";

const N = 12, GAP_S = 0.2, WINDOW_S = 30, RUNGS = [0.15, 0.15, 0.15], CLIP_BLOCKS = 25, T0_US = 1_700_000_000_000_000;
const WINDOW = fetchWindowBlocks(WINDOW_S, GAP_S);
const MAX_HEAP_MB = 64;

/** The clip of fetch-bench.ts: random frames of objectBytes, so that every block's datagrams are fresh buffers. */
function clip(objectBytes: number): MediaBlocks {
  const r = rng(22);
  const samples = Array.from({ length: CLIP_BLOCKS * N }, (_, i) => ({
    key: i % N === 0, payload: Uint8Array.from({ length: objectBytes }, () => Math.floor(r() * 256)),
  }));
  return new MediaBlocks({ codec: "av01.0.08M.08", width: 1280, height: 720, fps: 60, samples }, N, GAP_S);
}

/** The prototype ring: each track's datagrams as produced, the last WINDOW blocks. */
class Ring {
  readonly blocks = new Map<string, Datagram[][]>([SOURCE_TRACK, ...RUNGS.map((_, r) => repairTrackName(r + 1))].map((t) => [t, []]));
  first = 0;
  add(b: number, d: Datagram): void { (this.blocks.get(d.track)![b - this.first] ??= []).push(d); }
  evict(newest: number): void {
    for (; newest - this.first >= WINDOW; this.first++) for (const list of this.blocks.values()) list.shift();
  }
}

const mb = (n: number) => +(n / 2 ** 20).toFixed(2);
const usage = () => { const m = process.memoryUsage(); return m.heapUsed + m.arrayBuffers; };
async function settled(): Promise<number> {
  for (let i = 0; i < 3; i++) { globalThis.gc!(); await sleep(100); }
  return usage();
}

async function one(arm: "H" | "R", objectKb: number): Promise<object> {
  const media = clip(objectKb * 1000);
  const k = layoutBlock(media.objects(0, T0_US).map((o) => o.length), SYMBOL_SIZE).k;
  const h = new FetchHistory(WINDOW, RUNGS, media.blocksPerGroup), ring = new Ring();
  const before = await settled();
  // WINDOW + 1 blocks: once the last block's source is out, the window holds WINDOW whole blocks
  for (let b = 0; b <= WINDOW; b++) {
    const ds = [...blockDatagrams(b, media.objects(b, T0_US), RUNGS, media.blocksPerGroup)];
    if (arm === "H") {
      h.begin(b, ds.filter((d) => d.track === SOURCE_TRACK).length);
      for (const d of ds) if (d.track === SOURCE_TRACK) h.add(d.track, b, d);
      h.sourceOut(b);
      for (const d of ds) if (d.track !== SOURCE_TRACK) h.add(d.track, b, d);
    } else {
      for (const d of ds) ring.add(b, d);
      ring.evict(b);
    }
  }
  globalThis.gc!();
  const oneGc = usage();
  const after = await settled();
  // read after the measurement, so the window is alive through it
  const payload = arm === "H" ? h.heldBytes().window
    : [...ring.blocks.values()].flat(2).reduce((n, d) => n + d.payload.length, 0);
  return { arm, objectKb, k, m: rungSlices(k, RUNGS).at(-1)!.stop, window: WINDOW, payloadMB: mb(payload),
    heapPlusArrayBuffersMB: { full: mb(after), window: mb(after - before) }, oneGcMB: { full: mb(oneGc), window: mb(oneGc - before) } };
}

type Row = { arm: "H" | "R"; heapPlusArrayBuffersMB: { full: number; window: number }; oneGcMB: { full: number }; payloadMB: number };
const median = (xs: number[]) => {
  const s = [...xs].sort((a, b) => a - b), h = s.length >> 1;
  return s.length % 2 ? s[h] : +((s[h - 1] + s[h]) / 2).toFixed(2);
};
const spread = (xs: number[]) => `${median(xs)} (${Math.min(...xs)}–${Math.max(...xs)})`;

function drive(runs: number, objectKb: number): void {
  console.log(JSON.stringify({ runtime: `node ${process.version}`, runs, objectKb, window: WINDOW, gapS: GAP_S }));
  const rows: Row[] = [];
  for (let i = 0; i < runs; i++) {
    for (const arm of ["H", "R"]) {
      const p = spawnSync(process.execPath, ["--expose-gc", process.argv[1], "--one", arm, String(objectKb)], { encoding: "utf8" });
      if (p.status !== 0) throw new Error(`run ${arm}: ${p.stderr}`);
      const row = JSON.parse(p.stdout) as Row;
      console.log(JSON.stringify(row));
      rows.push(row);
    }
  }
  for (const arm of ["H", "R"] as const) {
    const of = rows.filter((r) => r.arm === arm);
    const full = of.map((r) => r.heapPlusArrayBuffersMB.full), win = of.map((r) => r.heapPlusArrayBuffersMB.window);
    const quick = of.map((r) => r.oneGcMB.full);
    const what = `12x${objectKb} kB ${arm === "H" ? "FetchHistory" : "prototype ring"} heap+arrayBuffers MB, whole process ${spread(full)}, `
      + `the window ${spread(win)}, payload ${of[0].payloadMB}; above ${MAX_HEAP_MB}: ${full.filter((x) => x > MAX_HEAP_MB).length} of ${full.length} `
      + `(right after one gc: ${spread(quick)}, above ${MAX_HEAP_MB}: ${quick.filter((x) => x > MAX_HEAP_MB).length})`;
    if (arm === "H") console.log(`${median(full) <= MAX_HEAP_MB ? "PASS" : "FAIL"} ${what}; criterion ≤ ${MAX_HEAP_MB}`);
    else console.log(`INFO ${what}`);
  }
}

if (process.argv[2] === "--one") console.log(JSON.stringify(await one(process.argv[3] as "H" | "R", Number(process.argv[4]))));
else drive(Number(process.argv[2] ?? 5), Number(process.argv[3] ?? 15));
