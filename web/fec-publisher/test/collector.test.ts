// Which blocks subscribe-check counts after a late join; and the collector decoding each block with the
// code its datagrams' codec names, on block 0 of the arm-B blocks of swif-vectors.json (k = 125).
//
//   node --test test/collector.test.ts

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { layoutBlock, toSymbols } from "fec-decoder/src/layout.ts";
import { repairObjects, repairTrackName, rungSlices, sourceObjects } from "fec-decoder/src/schedule.ts";
import { encodeSwif } from "fec-decoder/src/swif.ts";
import { encode } from "fec-decoder/src/encoder.ts";
import { CODEC_SWIF, CODEC_ZFEC, packRepairObject, parseRepairObject } from "fec-decoder/src/wire.ts";
import { BlockCollector, catalogCollector, countedBlocks, gather, leastLastBlock, type Arrival, type Received } from "../src/collector.ts";
import { catalog } from "fec-decoder/src/catalog.ts";
import { SOURCE_TRACK } from "../src/producer.ts";

const span = (track: string, from: number, to: number, at: number): Arrival[] =>
  Array.from({ length: to - from + 1 }, (_, i) => ({ track, block: from + i, at }));

test("rungs that start groups after src: counting starts where every track has delivered", () => {
  // src from block 34 (before the last SUBSCRIBE_OK at t=10), the rungs from block 36
  const arrivals = [...span("src", 34, 34, 5), ...span("src", 35, 40, 20), ...span("rep1", 36, 40, 20), ...span("rep2", 37, 40, 20)];
  assert.deepEqual(countedBlocks(arrivals, ["src", "rep1", "rep2"], 10), [37, 38, 39]);
});

test("every track from the same block: after the blocks seen before SUBSCRIBE_OK", () => {
  const arrivals = [...span("src", 10, 11, 5), ...span("rep1", 10, 11, 5), ...span("src", 12, 15, 20), ...span("rep1", 12, 15, 20)];
  assert.deepEqual(countedBlocks(arrivals, ["src", "rep1"], 10), [12, 13, 14]);
});

test("a block missing on one track after the join is still counted", () => {
  const arrivals = [...span("src", 5, 9, 20), ...span("rep1", 5, 6, 20), ...span("rep1", 8, 9, 20)];
  assert.deepEqual(countedBlocks(arrivals, ["src", "rep1"], 10), [6, 7, 8]);
});

test("a track that delivered nothing: no block is counted", () => {
  assert.deepEqual(countedBlocks(span("src", 1, 9, 20), ["src", "rep1"], 10), []);
});

test("leastLastBlock: 32 s at 0.2 s a block from the first block after SUBSCRIBE_OK, less 5 % and 3", () => {
  const arrivals = [...span("src", 10, 11, 5), ...span("src", 12, 200, 20)];
  assert.equal(leastLastBlock(arrivals, 10, 32, 0.2), 12 + 152 - 3);
  assert.equal(leastLastBlock(span("src", 1, 9, 5), 10, 32, 0.2), undefined);
});

// The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 3d690a3).
const swifBlock = (JSON.parse(readFileSync(new URL("../../fec-decoder/test/swif-vectors.json", import.meta.url), "utf8")) as
  { blocks: { k: number; sizes: number[]; objects: string[]; repair_objects: string[] }[] }).blocks[2];
const swifObjects = swifBlock.objects.map((s) => new Uint8Array(Buffer.from(s, "base64")));

// Byte lists compared one by one: a mismatch names the first differing list and byte, instead of a
// diff of whole blocks.
function sameBytes(actual: Uint8Array[] | false, expected: Uint8Array[], what = "") {
  assert.ok(actual, `${what} missing`);
  assert.equal(actual.length, expected.length, `${what} count`);
  actual.forEach((a, i) => {
    if (a.length !== expected[i].length) assert.fail(`${what} ${i}: ${a.length} B, expected ${expected[i].length} B`);
    const p = a.findIndex((x, q) => x !== expected[i][q]);
    if (p >= 0) assert.fail(`${what} ${i}, byte ${p}: ${a[p]}, expected ${expected[i][p]}`);
  });
}

interface Datagram { track: string; group: number; object: number; payload: Uint8Array; j: number }

// Block b's codec 3 datagrams as the schedule writes them, three rungs of 0.15; j is the source symbol
// index on src and the global repair index on a rung.
function swifDatagrams(b: number, bpg = 1, srcCodec = CODEC_SWIF): Datagram[] {
  const lay = layoutBlock(swifBlock.sizes);
  const slices = rungSlices(lay.k, [0.15, 0.15, 0.15]);
  const repair = encodeSwif(toSymbols(lay, swifObjects), slices.at(-1)!.stop);
  const vector = swifBlock.repair_objects.map((s) => parseRepairObject(new Uint8Array(Buffer.from(s, "base64"))).symbol);
  sameBytes(repair, vector.slice(0, repair.length), "repair symbol");
  return [
    ...sourceObjects(b, swifObjects, bpg, srcCodec).map((x, j) => ({ track: SOURCE_TRACK, ...x, j })),
    ...slices.flatMap((sl, r) => repairObjects(b, sl, swifBlock.sizes, repair, bpg, CODEC_SWIF)
      .map((x, n) => ({ track: repairTrackName(r + 1), ...x, j: sl.start + n }))),
  ];
}

function collect(ds: Datagram[], keep: (d: Datagram) => boolean, bpg = 1): BlockCollector {
  const c = new BlockCollector(bpg);
  for (const d of ds) if (keep(d)) c.add(d.track, d.group, d.object, d.payload);
  return c;
}

const isSrc = (d: Datagram) => d.track === SOURCE_TRACK;

test("codec 3: exactly as many repair symbols as lost ones is lost when they don't decode, one more recovers", () => {
  // lost source symbols 91 and 123 with repair 0 and 1 fail, with 0, 1 and 2 succeed (confirmed with the
  // Python reference decoder, fecmoq SwifCoder.decode, foucast/fec-with-moq 3d690a3)
  const ds = swifDatagrams(0);
  const lostSrc = (d: Datagram) => isSrc(d) && (d.j === 91 || d.j === 123);
  const two = collect(ds, (d) => !lostSrc(d) && (isSrc(d) || d.j < 2)).decode(0);
  assert.equal(two.status, "lost");
  assert.equal(two.repair, 2);
  assert.equal(two.source, swifBlock.k - 2);
  const three = collect(ds, (d) => !lostSrc(d) && (isSrc(d) || d.j < 3)).decode(0);
  assert.equal(three.status, "recovered");
  sameBytes(three.status === "recovered" && three.objects, swifObjects, "object");
});

for (const bpg of [1, 10]) {
  test(`codec 3, ${bpg} block(s) a group: rung 2 alone recovers, each symbol decoded with its global repair index`, () => {
    const b = 13;
    const ds = swifDatagrams(b, bpg);
    const lost = new Set([5, 40, 41, 77, 124]);
    const c = collect(ds, (d) => (isSrc(d) && !lost.has(d.j)) || d.track === repairTrackName(2), bpg);
    assert.deepEqual(c.blockIds(), [b]);
    const r = c.decode(b);
    assert.equal(r.status, "recovered", r.status === "lost" ? r.reason : "");
    sameBytes(r.status === "recovered" && r.objects, swifObjects, "object");
  });
}

test("codec 3: every datagram received is intact", () => {
  const r = collect(swifDatagrams(0), () => true).decode(0);
  assert.equal(r.status, "intact");
  sameBytes(r.status === "intact" && r.objects, swifObjects, "object");
});

test("codec 3, per-rung object ids: an INDEXED repair datagram is placed by the global repair index it carries", () => {
  // rung 2 sent as object ids 0..18 (the position in the rung) with the global repair index 19 + n in
  // the payload; keyed by the object id, rung 2 would be decoded with rung 1's coefficients
  const ds = swifDatagrams(0);
  const lost = new Set([5, 40, 41, 77, 124]);
  const c = new BlockCollector();
  for (const d of ds) if (isSrc(d) && !lost.has(d.j)) c.add(d.track, d.group, d.object, d.payload);
  ds.filter((d) => d.track === repairTrackName(2)).forEach((d, n) => {
    const r = parseRepairObject(d.payload);
    assert.equal(r.index, null);
    c.add(d.track, d.group, n, packRepairObject(r.sizes, r.symbol, CODEC_SWIF, d.j));
  });
  const r = c.decode(0);
  assert.equal(r.status, "recovered", r.status === "lost" ? r.reason : "");
  sameBytes(r.status === "recovered" && r.objects, swifObjects, "object");
});

test("codec 2 source datagrams with codec 3 repair: the block is refused, not decoded", () => {
  const ds = swifDatagrams(0, 1, 2);
  for (const keep of [(d: Datagram) => !(isSrc(d) && d.j === 7), () => true]) {
    const c = collect(ds, keep);
    assert.equal(c.malformed, 0);
    const r = c.decode(0);
    assert.equal(r.status, "lost");
    assert.match(r.status === "lost" ? r.reason : "", /codecs 2, 3 in one block/);
  }
});

test("the catalog's codec 3: a datagram of another codec is dropped and counted apart; the rest decodes", () => {
  const ds = swifDatagrams(0);
  const relabel = new Set([3, 50, 90]);
  const c = new BlockCollector(1, CODEC_SWIF);
  for (const d of ds) {
    if (!isSrc(d) || !relabel.has(d.j)) { c.add(d.track, d.group, d.object, d.payload); continue; }
    const q = Uint8Array.from(d.payload);
    q[0] = 2;
    c.add(d.track, d.group, d.object, q);
  }
  assert.equal(c.codecMismatch, relabel.size);
  assert.equal(c.malformed, 0);
  assert.match(c.codecFailure()!, /^3 datagram\(s\) of a codec other than the catalog's 3$/);
  const r = c.decode(0);
  assert.equal(r.status, "recovered", r.status === "lost" ? r.reason : "");
  sameBytes(r.status === "recovered" && r.objects, swifObjects, "object");
});

test("the catalog's codec 2 with codec 3 datagrams: every datagram is dropped, no block is gathered", () => {
  const ds = swifDatagrams(0);
  const c = collect(ds, () => true);
  const rs = new BlockCollector(1, 2);
  for (const d of ds) rs.add(d.track, d.group, d.object, d.payload);
  assert.equal(rs.codecMismatch, ds.length);
  assert.equal(rs.malformed, 0);
  assert.deepEqual(rs.blockIds(), []);
  assert.equal(c.codecMismatch, 0);
  assert.equal(c.codecFailure(), undefined);
});

test("a codec 1 (zfec) block is refused, not decoded", () => {
  const sizes = [700, 900];
  const c = new BlockCollector();
  c.add(SOURCE_TRACK, 0, 0, packRepairObject(sizes, new Uint8Array(1100), CODEC_ZFEC));
  c.add(repairTrackName(1), 0, 0, packRepairObject(sizes, new Uint8Array(1100), CODEC_ZFEC));
  const r = c.decode(0);
  assert.equal(r.status, "lost");
  assert.match(r.status === "lost" ? r.reason : "", /codec 1 has no decoder/);
});

// The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_catalog_vectors.py (foucast/fec-with-moq d0c35e5).
const catalogCases = (JSON.parse(readFileSync(new URL("../../fec-decoder/test/catalog-vectors.json", import.meta.url), "utf8")) as
  { cases: (Parameters<typeof catalog>[1] & { media: Parameters<typeof catalog>[0]; json: string })[] }).cases;
const xfecOf = (tracks: { packaging: string; "x-fec"?: unknown }[]) =>
  tracks.find((t) => t.packaging === "x-fec-source")!["x-fec"] as Record<string, unknown>;

test("catalogCollector: the reference catalogs give a codec 2 collector, which drops codec 3 datagrams", () => {
  const ds = swifDatagrams(0);
  for (const c of catalogCases) {
    const named = catalogCollector(xfecOf(JSON.parse(c.json).tracks), 1);
    assert.ok("collector" in named, "refused" in named ? named.refused : "");
    assert.equal(named.codec, 2);
    for (const d of ds.slice(0, 5)) named.collector.add(d.track, d.group, d.object, d.payload);
    assert.equal(named.collector.codecMismatch, 5);
    assert.equal(named.collector.malformed, 0);
  }
});

test("catalogCollector: a swif catalog gives a codec 3 collector that decodes the codec 3 datagrams", () => {
  const c = catalogCases[0];
  const named = catalogCollector(xfecOf(catalog(c.media, { ...c, coder: "swif" }).tracks as never), 1);
  assert.ok("collector" in named);
  assert.equal(named.codec, 3);
  for (const d of swifDatagrams(0)) if (!(isSrc(d) && d.j === 9)) named.collector.add(d.track, d.group, d.object, d.payload);
  assert.equal(named.collector.malformed, 0);
  assert.equal(named.collector.codecMismatch, 0);
  const r = named.collector.decode(0);
  assert.equal(r.status, "recovered", r.status === "lost" ? r.reason : "");
  sameBytes(r.status === "recovered" && r.objects, swifObjects, "object");
});

test("catalogCollector: a catalog naming no code decoded here is refused", () => {
  for (const x of [{ scheme: "rs-cauchy-gf256", codec: 3 }, { scheme: "rlc-gf256" }, { scheme: "rs-vandermonde", codec: 2 }, {}]) {
    const named = catalogCollector(x, 1);
    assert.ok("refused" in named, JSON.stringify(x));
    assert.match(named.refused, /is not a code decoded here/);
  }
});

// What arrived per track and per block, worked out the way subscribe-check did before codec checks:
// every datagram counted. The reference for a run whose datagrams all carry the catalog's codec.
function counted(ds: Received[], bpg: number) {
  const counts: Record<string, number> = {};
  const got = new Map<number, Record<string, number>>();
  const arrivals: Arrival[] = [];
  for (const { track, group, object, at } of ds) {
    counts[track] = (counts[track] ?? 0) + 1;
    const b = bpg === 1 ? group : group * bpg + Math.floor(object / 256);
    arrivals.push({ track, block: b, at });
    const g = got.get(b) ?? {};
    g[track] = (g[track] ?? 0) + 1;
    got.set(b, g);
  }
  return { counts, got, arrivals };
}

const received = (ds: Datagram[]): Received[] => ds.map((d, i) => ({ track: d.track, group: d.group, object: d.object, payload: d.payload, at: i }));

for (const [bpg, codec] of [[1, CODEC_SWIF], [10, CODEC_SWIF], [1, undefined]] as const) {
  test(`gather, ${bpg} block(s) a group, catalog codec ${codec ?? "none"}: every datagram of the catalog's codec counted as before`, () => {
    const ds = received(swifDatagrams(13, bpg));
    ds.push({ track: SOURCE_TRACK, group: ds[0].group, object: 200, payload: Uint8Array.of(9, 0), at: ds.length });   // doesn't parse
    const c = new BlockCollector(bpg, codec);
    assert.deepEqual(gather(c, ds, bpg), counted(ds, bpg));
    assert.equal(c.malformed, 1);
    assert.equal(c.codecMismatch, 0);
    assert.equal(c.codecFailure(), undefined);
  });
}

test("gather: under a Reed-Solomon catalog every datagram of a Reed-Solomon block is counted as before, no failure", () => {
  const objects = Array.from({ length: 12 }, (_, i) => Uint8Array.from({ length: 600 + 400 * i }, (_, p) => (i + p) & 0xff));
  const lay = layoutBlock(objects.map((o) => o.length));
  const slices = rungSlices(lay.k, [0.15, 0.15, 0.15]);
  const rep = encode(toSymbols(lay, objects), slices.at(-1)!.stop);
  const ds = received([
    ...sourceObjects(4, objects).map((x, j) => ({ track: SOURCE_TRACK, ...x, j })),
    ...slices.flatMap((sl, r) => repairObjects(4, sl, objects.map((o) => o.length), rep).map((x, n) => ({ track: repairTrackName(r + 1), ...x, j: sl.start + n }))),
  ]);
  const c = new BlockCollector(1, 2);
  assert.deepEqual(gather(c, ds, 1), counted(ds, 1));
  assert.equal(c.codecFailure(), undefined);
  assert.equal(c.decode(4).status, "intact");
});

test("gather: a datagram of another codec than the catalog's is left out of what arrived, and fails the run", () => {
  const all = received(swifDatagrams(0));
  const wrong = new Set([2, 40, 41]);
  const ds = all.map((d, i) => {
    if (!wrong.has(i)) return d;
    const q = Uint8Array.from(d.payload);
    q[0] = (q[0] & 0x80) | 2;
    return { ...d, payload: q };
  });
  const c = new BlockCollector(1, CODEC_SWIF);
  assert.deepEqual(gather(c, ds, 1), counted(ds.filter((_, i) => !wrong.has(i)), 1));
  assert.equal(c.codecMismatch, 3);
  assert.equal(c.malformed, 0);
  assert.equal(c.codecFailure(), "3 datagram(s) of a codec other than the catalog's 3");
  // every datagram of the other codec: nothing arrived, every one counted apart
  const rs = new BlockCollector(1, 2);
  assert.deepEqual(gather(rs, all, 1), { counts: {}, got: new Map(), arrivals: [] });
  assert.equal(rs.codecFailure(), `${all.length} datagram(s) of a codec other than the catalog's 2`);
});

test("codec 3: a repair datagram of the wrong length makes the block lost, not an exception", () => {
  const ds = swifDatagrams(0);
  const c = new BlockCollector(1, CODEC_SWIF);
  for (const d of ds) {
    if (isSrc(d) && d.j === 5) continue;
    c.add(d.track, d.group, d.object, d.track === repairTrackName(1) && d.j === 0 ? d.payload.subarray(0, d.payload.length - 100) : d.payload);
  }
  const r = c.decode(0);
  assert.equal(r.status, "lost");
  assert.match(r.status === "lost" ? r.reason : "", /equal length/);
});
