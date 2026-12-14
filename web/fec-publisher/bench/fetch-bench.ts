// A media FETCH answered two ways, before either is integrated (plan for GH#22, 4.1): A regenerates
// each block asked for from the schedule (a rung encodes only its own repair rows, `src` encodes
// nothing), B sends from a ring of the last WINDOW blocks' datagrams, recorded as they were sent.
// The window is filled by producing its blocks back to back, not in real time. Per run, in a fresh
// process: CPU and wall time of a full-window FETCH of each track with nothing else running; the
// event-loop delay while a recovery (every track at once) runs next to live sending at the block
// rate; and B's heap plus arrayBuffers with a full window. The driver runs each arm RUNS times per
// block size and checks the medians against the criterion written in the plan before any run.
//
//   node bench/fetch-bench.ts [runs]          # the driver
//   node --expose-gc bench/fetch-bench.ts --one A|B <object kB>

import { spawnSync } from "node:child_process";
import { cpus } from "node:os";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { setImmediate as yieldLoop } from "node:timers/promises";
import { encodeFetchObject18, type FetchObjectPrior18 } from "@openmoq/transport";
import { cauchy } from "fec-decoder/src/decoder.ts";
import { mulAddInto } from "fec-decoder/src/gf256.ts";
import { layoutBlock, SYMBOL_SIZE, toSymbols } from "fec-decoder/src/layout.ts";
import { repairObjects, repairTrackName, rungSlices, sourceObjects } from "fec-decoder/src/schedule.ts";
import { MediaBlocks } from "../src/media.ts";
import { blockDatagrams, rng, SOURCE_TRACK, type Datagram } from "../src/producer.ts";

const N = 12, GAP_S = 0.2, WINDOW = 150, RUNGS = [0.15, 0.15, 0.15], CLIP_BLOCKS = 25, T0_US = 1_700_000_000_000_000;
const TRACKS = [SOURCE_TRACK, ...RUNGS.map((_, r) => repairTrackName(r + 1))];
/** Event-loop delay is read over the recovery, and over at least this long of live sending. */
const MIN_LIVE_MS = 2000;
const MAX_HEAP_MB = 64;

function clip(objectBytes: number): MediaBlocks {
  const r = rng(22);
  const samples = Array.from({ length: CLIP_BLOCKS * N }, (_, i) => ({
    key: i % N === 0, payload: Uint8Array.from({ length: objectBytes }, () => Math.floor(r() * 256)),
  }));
  return new MediaBlocks({ codec: "av01.0.08M.08", width: 1280, height: 720, fps: 60, samples }, N, GAP_S);
}

/** A: block b's objects on one track, regenerated; a rung computes only the repair rows of its slice. */
function regenerate(media: MediaBlocks, b: number, track: string): Datagram[] {
  const objects = media.objects(b, T0_US);
  if (track === SOURCE_TRACK) return sourceObjects(b, objects, media.blocksPerGroup).map((o) => ({ track, ...o }));
  const sizes = objects.map((o) => o.length);
  const lay = layoutBlock(sizes, SYMBOL_SIZE);
  const source = toSymbols(lay, objects);
  const slice = rungSlices(lay.k, RUNGS)[TRACKS.indexOf(track) - 1];
  const repair: Uint8Array[] = [];
  for (let j = slice.start; j < slice.stop; j++) {
    const row = new Uint8Array(SYMBOL_SIZE);
    source.forEach((s, c) => mulAddInto(row, s, cauchy(lay.k, j, c)));
    repair[j] = row;
  }
  return repairObjects(b, slice, sizes, repair, media.blocksPerGroup).map((o) => ({ track, ...o }));
}

/** B: the datagrams each track sent, block by block, the last WINDOW blocks. */
class Ring {
  readonly blocks = new Map<string, Datagram[][]>(TRACKS.map((t) => [t, []]));
  first = 0;
  add(b: number, d: Datagram): void {
    const list = this.blocks.get(d.track)!;
    (list[b - this.first] ??= []).push(d);
  }
  evict(newest: number): void {
    while (newest - this.first >= WINDOW) {
      for (const list of this.blocks.values()) list.shift();
      this.first++;
    }
  }
}

interface Arm { name: "A" | "B"; media: MediaBlocks; ring: Ring; newest: number }

function produce(arm: Arm, b: number): void {
  for (const d of blockDatagrams(b, arm.media.objects(b, T0_US), RUNGS, arm.media.blocksPerGroup)) {
    if (arm.name === "B") arm.ring.add(b, d);
  }
  if (arm.name === "B") arm.ring.evict(b);
  arm.newest = b;
}

/** One full-window FETCH of a track: each object serialized as on a FETCH stream, a yield per block. */
async function fetchWindow(arm: Arm, track: string): Promise<number> {
  const newest = arm.newest, oldest = Math.max(0, newest - WINDOW + 1);
  const ring = arm.name === "B" ? arm.ring.blocks.get(track)!.slice(oldest - arm.ring.first) : [];
  let prior: FetchObjectPrior18 | undefined, bytes = 0;
  for (let b = oldest; b <= newest; b++) {
    const block = arm.name === "A" ? regenerate(arm.media, b, track) : ring[b - oldest];
    for (const d of block) {
      const e = encodeFetchObject18({ groupId: BigInt(d.group), subgroupId: 0n, objectId: BigInt(d.object),
        publisherPriority: 128, payload: d.payload }, prior, prior === undefined, "ascending");
      prior = e.nextPrior;
      bytes += e.bytes.length;
    }
    await yieldLoop();
  }
  return bytes;
}

function checkSameObjects(arm: Arm): void {
  const b = arm.newest;
  for (const track of TRACKS) {
    const a = regenerate(arm.media, b, track), r = arm.ring.blocks.get(track)![b - arm.ring.first];
    const same = a.length === r.length && a.every((d, i) => d.group === r[i].group && d.object === r[i].object
      && d.payload.length === r[i].payload.length && d.payload.every((x, j) => x === r[i].payload[j]));
    if (!same) throw new Error(`block ${b} ${track}: A's regenerated objects differ from what B recorded`);
  }
}

const mb = (n: number) => +(n / 2 ** 20).toFixed(2);
const memory = () => { globalThis.gc!(); const m = process.memoryUsage(); return m.heapUsed + m.arrayBuffers; };

async function one(name: "A" | "B", objectKb: number): Promise<object> {
  const media = clip(objectKb * 1000);
  const k = layoutBlock(media.objects(0, T0_US).map((o) => o.length), SYMBOL_SIZE).k;
  const arm: Arm = { name, media, ring: new Ring(), newest: -1 };
  const before = memory();
  for (let b = 0; b < WINDOW; b++) produce(arm, b);
  const after = memory();
  if (name === "B") checkSameObjects(arm);

  const cpuS: Record<string, number> = {}, wallMs: Record<string, number> = {};
  for (const t of TRACKS) {
    const c0 = process.cpuUsage(), w0 = performance.now();
    await fetchWindow(arm, t);
    const c = process.cpuUsage(c0);
    cpuS[t] = +((c.user + c.system) / 1e6).toFixed(4);
    wallMs[t] = +(performance.now() - w0).toFixed(1);
  }

  let next = arm.newest + 1;
  const live = setInterval(() => produce(arm, next++), GAP_S * 1000);
  const h = monitorEventLoopDelay({ resolution: 1 });
  h.enable();
  const r0 = performance.now();
  await Promise.all([Promise.all(TRACKS.map((t) => fetchWindow(arm, t))), new Promise((r) => setTimeout(r, MIN_LIVE_MS))]);
  const recoveryMs = performance.now() - r0;
  h.disable();
  clearInterval(live);
  const ms = (ns: number) => +(ns / 1e6).toFixed(2);
  return {
    arm: name, objectKb, k, m: rungSlices(k, RUNGS).at(-1)!.stop, cpuS, wallMs, recoveryMs: +recoveryMs.toFixed(1),
    loopDelayMs: { p50: ms(h.percentile(50)), p99: ms(h.percentile(99)), max: ms(h.max) },
    heapPlusArrayBuffersMB: { full: mb(after), window: mb(after - before) },
  };
}

type Row = Awaited<ReturnType<typeof one>> & {
  arm: "A" | "B"; objectKb: number; cpuS: Record<string, number>; loopDelayMs: { p99: number };
  heapPlusArrayBuffersMB: { full: number; window: number };
};

const median = (xs: number[]) => { const s = [...xs].sort((a, b) => a - b), h = s.length >> 1; return s.length % 2 ? s[h] : (s[h - 1] + s[h]) / 2; };
const spread = (xs: number[]) => `${median(xs)} (${Math.min(...xs)}–${Math.max(...xs)})`;
/** B's median is at most A's plus max(10 % of A's, the floor). */
const within = (b: number, a: number, floor: number) => b <= a + Math.max(0.1 * a, floor);

function drive(runs: number): void {
  console.log(JSON.stringify({ runtime: `node ${process.version}`, cpu: cpus()[0]?.model, runs, window: WINDOW, gapS: GAP_S }));
  const rows: Row[] = [];
  for (const objectKb of [3, 15]) {
    for (let i = 0; i < runs; i++) {
      for (const arm of ["A", "B"]) {
        const p = spawnSync(process.execPath, ["--expose-gc", process.argv[1], "--one", arm, String(objectKb)], { encoding: "utf8" });
        if (p.status !== 0) throw new Error(`run ${arm} ${objectKb} kB: ${p.stderr}`);
        const row = JSON.parse(p.stdout) as Row;
        console.log(JSON.stringify(row));
        rows.push(row);
      }
    }
  }
  let pass = true;
  const verdict = (ok: boolean, what: string) => { pass &&= ok; console.log(`${ok ? "PASS" : "FAIL"} ${what}`); };
  for (const objectKb of [3, 15]) {
    const of = (arm: string) => rows.filter((r) => r.arm === arm && r.objectKb === objectKb);
    const p99 = (arm: string) => of(arm).map((r) => r.loopDelayMs.p99);
    verdict(within(median(p99("B")), median(p99("A")), 1),
      `12x${objectKb} kB (1) p99 event-loop delay ms: B ${spread(p99("B"))}, A ${spread(p99("A"))}`);
    for (const t of TRACKS) {
      const cpu = (arm: string) => of(arm).map((r) => r.cpuS[t]);
      verdict(within(median(cpu("B")), median(cpu("A")), 0.001),
        `12x${objectKb} kB (2) CPU-s per ${t} FETCH: B ${spread(cpu("B"))}, A ${spread(cpu("A"))}`);
    }
    const heap = of("B").map((r) => r.heapPlusArrayBuffersMB.full), win = of("B").map((r) => r.heapPlusArrayBuffersMB.window);
    const what = `12x${objectKb} kB (3) B heap+arrayBuffers MB, whole process ${spread(heap)}, the window ${spread(win)}`;
    if (objectKb === 15) verdict(median(heap) <= MAX_HEAP_MB, `${what}; criterion ≤ ${MAX_HEAP_MB}`);
    else console.log(`INFO ${what}`);
  }
  console.log(pass ? "The bench supports B" : "The bench does not support B");
}

if (process.argv[2] === "--one") console.log(JSON.stringify(await one(process.argv[3] as "A" | "B", Number(process.argv[4]))));
else drive(Number(process.argv[2] ?? 5));
