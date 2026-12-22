// The codec dispatch: coderFor picks the Reed-Solomon code for codec 2 and the random linear code for
// codec 3, and decodeBlock decodes a block with the code its repair objects name, refusing a codec with
// no decoder and a block whose repair objects mix codecs. The codec 3 blocks are those of
// swif-vectors.json, the codec 2 blocks those of vectors.json.
//
//   node --test test/coder.test.ts

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { coderFor, hasCoder } from "../src/coder.ts";
import { decodeBlock, recoverSymbols } from "../src/decoder.ts";
import { encode } from "../src/encoder.ts";
import { layoutBlock, toSymbols } from "../src/layout.ts";
import { encodeSwif, recoverSymbolsSwif } from "../src/swif.ts";
import { CODEC_ISAL, CODEC_SWIF, CODEC_ZFEC, packRepairObject, parseRepairObject } from "../src/wire.ts";

const load = (f: string) => JSON.parse(readFileSync(new URL(f, import.meta.url), "utf8"));
const bytes = (s: string) => new Uint8Array(Buffer.from(s, "base64"));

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

interface DecodeCase { name: string; missing_symbols: number[]; repair_available: number[]; expect: "ok" | "fail";
  lost_objects?: number[] }
interface Block { name: string; k: number; m: number; symbol_size: number; sizes: number[]; objects: string[];
  repair_objects: string[]; cases: DecodeCase[] }
const swif: Block[] = load("./swif-vectors.json").blocks;
const isal: Block[] = load("./vectors.json").blocks;

// The objects of block b received, all but `lost`, and its repair objects `available` keyed by MoQ object id.
function input(b: Block, lost: number[], available: number[]) {
  const objects = b.objects.map(bytes);
  return {
    objects,
    block: {
      sizes: b.sizes,
      objects: new Map(objects.map((o, i) => [i, o] as const).filter(([i]) => !lost.includes(i))),
      repair: new Map(available.map((j) => [j, bytes(b.repair_objects[j])])),
      symbolSize: b.symbol_size,
    },
  };
}

test("coderFor: codec 2 is the Reed-Solomon code, codec 3 the random linear code", () => {
  assert.equal(coderFor(CODEC_ISAL).encode, encode);
  assert.equal(coderFor(CODEC_ISAL).recover, recoverSymbols);
  assert.equal(coderFor(CODEC_SWIF).encode, encodeSwif);
  assert.equal(coderFor(CODEC_SWIF).recover, recoverSymbolsSwif);
  // the two codes give different repair from the same source
  const source = Array.from({ length: 10 }, (_, i) => Uint8Array.from({ length: 16 }, (_, p) => (i * 13 + p * 5 + 1) & 0xff));
  assert.notDeepEqual(coderFor(CODEC_ISAL).encode(source, 4), coderFor(CODEC_SWIF).encode(source, 4));
});

test("coderFor: a codec with no coder here throws; hasCoder says which have one", () => {
  for (const codec of [0, CODEC_ZFEC, 4, 0x82, 0x83]) {
    assert.equal(hasCoder(codec), false);
    assert.throws(() => coderFor(codec), /no coder for repair codec id/);
  }
  assert.equal(hasCoder(CODEC_ISAL), true);
  assert.equal(hasCoder(CODEC_SWIF), true);
});

for (const [codec, blocks] of [[CODEC_SWIF, swif], [CODEC_ISAL, isal]] as const) {
  for (const b of blocks) for (const c of b.cases.filter((c) => c.lost_objects)) {
    test(`decodeBlock, codec ${codec}, ${b.name} (${c.name}): ${c.expect}`, () => {
      // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py
      // (foucast/fec-with-moq: swif-vectors.json at 3d690a3, vectors.json at 7f0cef9).
      const { objects, block } = input(b, c.lost_objects!, c.repair_available);
      assert.ok([...block.repair.values()].every((p) => parseRepairObject(p).codec === codec));
      const r = decodeBlock(block);
      assert.equal(r.ok ? "ok" : "fail", c.expect, r.ok ? "" : r.reason);
      if (r.ok) sameBytes(r.value, objects, "object");
    });
  }
}

test("decodeBlock: codec 3 repair objects are not decoded as codec 2", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 3d690a3).
  const b = swif[2];
  const { objects, block } = input(b, [3, 7], b.repair_objects.map((_, j) => j));
  const asIsal = new Map([...block.repair].map(([j, p]) => {
    const q = Uint8Array.from(p);
    q[0] = (q[0] & 0x80) | CODEC_ISAL;
    return [j, q];
  }));
  const r = decodeBlock({ ...block, repair: asIsal });
  assert.ok(!r.ok || r.value.some((o, i) => o.length !== objects[i].length || o.some((x, p) => x !== objects[i][p])),
    "the same symbols labelled codec 2 must not decode to the original objects");
  const ok = decodeBlock(block);
  assert.ok(ok.ok, ok.ok ? "" : ok.reason);
});

test("decodeBlock: repair objects of two codecs in one block are refused, in either order", () => {
  const objects = Array.from({ length: 6 }, (_, i) => Uint8Array.from({ length: 700 + 300 * i }, (_, p) => (i * 31 + p) & 0xff));
  const sizes = objects.map((o) => o.length);
  const lay = layoutBlock(sizes);
  const symbols = toSymbols(lay, objects);
  const rs = encode(symbols, 4), rl = encodeSwif(symbols, 4);
  const received = new Map(objects.map((o, i) => [i, o] as const).filter(([i]) => i !== 0 && i !== 5));
  for (const repair of [
    new Map([[0, packRepairObject(sizes, rs[0], CODEC_ISAL)], [1, packRepairObject(sizes, rl[1], CODEC_SWIF)]]),
    new Map([[0, packRepairObject(sizes, rl[0], CODEC_SWIF)], [1, packRepairObject(sizes, rs[1], CODEC_ISAL)]]),
    new Map([[0, packRepairObject(sizes, rl[0], CODEC_SWIF, 0)], [1, packRepairObject(sizes, rs[1], CODEC_ISAL, 1)]]),
  ]) {
    const r = decodeBlock({ sizes, objects: received, repair });
    assert.equal(r.ok, false);
    assert.match(r.ok ? "" : r.reason, /codecs [23] and [23] in one block/);
  }
  // and each code alone decodes the same loss
  for (const [codec, rep] of [[CODEC_ISAL, rs], [CODEC_SWIF, rl]] as const) {
    const r = decodeBlock({ sizes, objects: received, repair: new Map(rep.map((s, j) => [j, packRepairObject(sizes, s, codec)])) });
    assert.ok(r.ok, r.ok ? "" : r.reason);
    sameBytes(r.value, objects, `codec ${codec} object`);
  }
});

test("decodeBlock: a codec 1 (zfec) block is refused, not decoded", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 3d690a3).
  const b = swif[0];
  const { block } = input(b, [0], [0, 1, 2]);
  const zfec = new Map([...block.repair].map(([j, p]) => [j, packRepairObject(b.sizes, parseRepairObject(p).symbol, CODEC_ZFEC)]));
  const r = decodeBlock({ ...block, repair: zfec });
  assert.equal(r.ok, false);
  assert.match(r.ok ? "" : r.reason, /codec 1 has no decoder/);
});

test("decodeBlock: an unknown codec id (0, 4 and up) is a failure, not an exception", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 3d690a3).
  const b = swif[0];
  const { block } = input(b, [0], [0, 1, 2]);
  for (const id of [0, 4, 5, 0x7f]) for (const flag of [0, 0x80]) {
    const repair = new Map([...block.repair].map(([j, p]) => {
      const q = Uint8Array.from(p);
      q[0] = id | flag;
      return [j, q];
    }));
    const r = decodeBlock({ ...block, repair });
    assert.equal(r.ok, false);
    assert.match(r.ok ? "" : r.reason, new RegExp(`codec ${id} has no decoder`));
  }
});

test("decodeBlock, codec 3: INDEXED repair objects keyed by their position in the rung decode with the global index", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 3d690a3).
  // Rung 1 (global indices 0..18) is not received; rung 2 arrives with object ids 0..18, its position in
  // the rung, and the global index 19 + n in the payload. Keyed by the object id, the coefficients
  // would be rung 1's.
  const b = swif[2];
  const objects = b.objects.map(bytes);
  const rung2 = Array.from({ length: 19 }, (_, n) => 19 + n);
  const repair = new Map(rung2.map((j, n) => {
    const r = parseRepairObject(bytes(b.repair_objects[j]));
    return [n, packRepairObject(b.sizes, r.symbol, CODEC_SWIF, j)];
  }));
  const r = decodeBlock({ sizes: b.sizes, objects: new Map(objects.map((o, i) => [i, o] as const).filter(([i]) => i !== 1 && i !== 2)),
    repair, symbolSize: b.symbol_size });
  assert.ok(r.ok, r.ok ? "" : r.reason);
  sameBytes(r.value, objects, "object");
});
