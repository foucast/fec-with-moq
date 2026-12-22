// The random linear code of codec 3: TinyMT32 against RFC 8682 Section 2.3 and the reference
// outputs in swif-coefs-vectors.json; the coding coefficients against the same file, their prefix
// property and that none is 0; the encoder against swif-encoder-vectors.json and the blocks of the
// other two files, byte for byte.
//
// swif-coefs-vectors.json holds the 30-case coefficient set (keys 0, 1, 2, 255, 1000; k up to 256). The
// generator now copies a 20-case golden set (keys 0 to 3, k up to 130), which agrees on the 15 cases they share.
//
//   node --test test/swif.test.ts

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { mul } from "../src/gf256.ts";
import { layoutBlock, SYMBOL_SIZE, toSymbols } from "../src/layout.ts";
import { encodeSwif, MAX_REPAIR_KEY, swifCoef, swifCoefRow } from "../src/swif.ts";
import { TinyMT32 } from "../src/tinymt32.ts";
import { CODEC_ISAL, INDEXED, packRepairObject } from "../src/wire.ts";

const load = (f: string) => JSON.parse(readFileSync(new URL(f, import.meta.url), "utf8"));
const bytes = (s: string) => new Uint8Array(Buffer.from(s, "base64"));
const coefsVectors = load("./swif-coefs-vectors.json");
const encoderVectors = load("./swif-encoder-vectors.json");
const swifVectors = load("./swif-vectors.json");

const CODEC_SWIF = 3;

const draw = (seed: number, n: number) => {
  const prng = new TinyMT32(seed);
  return Array.from({ length: n }, () => prng.generateUint32());
};

// RFC 8682 Section 2.3, Figure 2: the first 50 outputs for seed 1.
const RFC8682_SEED1 = [
  2545341989, 981918433, 3715302833, 2387538352, 3591001365,
  3820442102, 2114400566, 2196103051, 2783359912, 764534509,
  643179475, 1822416315, 881558334, 4207026366, 3690273640,
  3240535687, 2921447122, 3984931427, 4092394160, 44209675,
  2188315343, 2908663843, 1834519336, 3774670961, 3019990707,
  4065554902, 1239765502, 4035716197, 3412127188, 552822483,
  161364450, 353727785, 140085994, 149132008, 2547770827,
  4064042525, 4078297538, 2057335507, 622384752, 2041665899,
  2193913817, 1080849512, 33160901, 662956935, 642999063,
  3384709977, 1723175122, 3866752252, 521822317, 2292524454,
];

test("TinyMT32: the first 50 outputs for seed 1 equal RFC 8682 Section 2.3", () => {
  assert.deepEqual(draw(1, 50), RFC8682_SEED1);
});

for (const { seed, outputs } of coefsVectors.tinymt32_raw as { seed: number; outputs: number[] }[]) {
  test(`swif-coefs-vectors.json tinymt32_raw: seed ${seed}`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 3d690a3).
    assert.deepEqual(draw(seed, outputs.length), outputs);
  });
}

test("TinyMT32: the largest seed is accepted, a seed outside 32 bits is not", () => {
  assert.equal(draw(0xffffffff, 4).every((v) => Number.isInteger(v) && v >= 0 && v <= 0xffffffff), true);
  for (const seed of [-1, 2 ** 32, 1.5, NaN]) assert.throws(() => new TinyMT32(seed), RangeError);
});

interface CoefCase { key: number; k: number; coefficients: number[] }
const coefCases: CoefCase[] = coefsVectors.coefficients.cases;

for (const c of coefCases) {
  test(`swif-coefs-vectors.json coefficients: key ${c.key}, k = ${c.k}`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 3d690a3).
    assert.deepEqual(Array.from(swifCoefRow(c.key, c.k)), c.coefficients);
    if (c.key < 256) assert.deepEqual(Array.from({ length: c.k }, (_, i) => swifCoef(c.key, i)), c.coefficients);
  });
}

test("coefficients: for every key of swif-coefs-vectors.json, a shorter k is a prefix of the longest row", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 3d690a3).
  for (const key of new Set(coefCases.map((c) => c.key))) {
    const rows = coefCases.filter((c) => c.key === key);
    const longest = swifCoefRow(key, Math.max(...rows.map((r) => r.k)));
    for (const r of rows) {
      assert.deepEqual(swifCoefRow(key, r.k), longest.subarray(0, r.k), `key ${key}, k = ${r.k}`);
      assert.deepEqual(r.coefficients, Array.from(longest.subarray(0, r.k)), `key ${key}, k = ${r.k}`);
    }
  }
});

// RFC 8681 Appendix A, Figure 9: the first 50 tinymt32_rand256() values for seed 1. None is 0, so
// they are also the first 50 coefficients for repair key 1.
const RFC8681_RAND256_SEED1 = [
  37, 225, 177, 176, 21, 246, 54, 139, 168, 237,
  211, 187, 62, 190, 104, 135, 210, 99, 176, 11,
  207, 35, 40, 113, 179, 214, 254, 101, 212, 211,
  226, 41, 234, 232, 203, 29, 194, 211, 112, 107,
  217, 104, 197, 135, 23, 89, 210, 252, 109, 166,
];

test("coefficients: repair key 1 equals RFC 8681 Appendix A, Figure 9", () => {
  assert.deepEqual(Array.from(swifCoefRow(1, 50)), RFC8681_RAND256_SEED1);
});

test("coefficients: every row of the 256 x 256 table is the same key's row, with no 0", () => {
  for (let j = 0; j < 256; j++) {
    const row = swifCoefRow(j, 256);
    for (let i = 0; i < 256; i++) {
      assert.notEqual(row[i], 0, `j=${j}, i=${i}`);
      if (swifCoef(j, i) !== row[i]) assert.fail(`j=${j}, i=${i}: table ${swifCoef(j, i)}, row ${row[i]}`);
    }
    for (const k of [1, 2, 17, 130, 255]) assert.deepEqual(swifCoefRow(j, k), row.subarray(0, k), `j=${j}, k = ${k}`);
  }
});

test("coefficients: no 0 for the larger repair keys either", () => {
  for (const key of [256, 1000, 4096, 40000, MAX_REPAIR_KEY]) {
    assert.equal(swifCoefRow(key, 256).every((c) => c !== 0), true, `key ${key}`);
  }
});

test("coefficients: out-of-range keys, k and indices are refused", () => {
  for (const key of [-1, MAX_REPAIR_KEY + 1, 0.5]) assert.throws(() => swifCoefRow(key, 1), RangeError);
  for (const k of [-1, 257, 1.5]) assert.throws(() => swifCoefRow(0, k), RangeError);
  for (const [j, i] of [[256, 0], [0, 256], [-1, 0], [0, -1], [0.5, 0]]) assert.throws(() => swifCoef(j, i), RangeError);
  assert.equal(swifCoefRow(0, 0).length, 0);
});

// wire.ts packs codecs 1 and 2 only; a codec 3 object has the same layout with 3 in the low 7 bits
// of the first byte.
function packSwif(sizes: number[], symbol: Uint8Array, index: number | null = null): Uint8Array {
  const p = packRepairObject(sizes, symbol, CODEC_ISAL, index);
  p[0] = (p[0] & INDEXED) | CODEC_SWIF;
  return p;
}

interface EncoderCase { name: string; k: number; m: number; symbol_size: number; sizes: number[]; padding: number;
  objects: string[]; repair: string[]; packed: string[]; packed_indexed: string[] }
const encoderCases: EncoderCase[] = encoderVectors.cases;

test("swif-encoder-vectors.json: codec swif, and the edge cases are there", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_encoder_vectors.py (foucast/fec-with-moq 3d690a3).
  assert.equal(encoderVectors.codec, "swif");
  const has = (f: (c: EncoderCase) => boolean) => encoderCases.some(f);
  assert.ok(has((c) => c.k === 1), "k = 1");
  assert.ok(has((c) => c.m === 0), "m = 0");
  assert.ok(has((c) => c.k + c.m === 256), "k + m = 256");
  assert.ok(has((c) => c.sizes.length === 255), "255 objects");
  assert.ok(has((c) => c.sizes.includes(65535)), "an object of 65535 B");
});

for (const c of encoderCases) {
  test(`swif-encoder-vectors.json ${c.name}: repair, packed and packed_indexed`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_encoder_vectors.py (foucast/fec-with-moq 3d690a3).
    const lay = layoutBlock(c.sizes, c.symbol_size);
    assert.equal(lay.k, c.k);
    assert.equal(lay.k * c.symbol_size - c.sizes.reduce((a, s) => a + s, 0), c.padding);
    const repair = encodeSwif(toSymbols(lay, c.objects.map(bytes)), c.m);
    assert.deepEqual(repair, c.repair.map(bytes));
    assert.deepEqual(repair.map((r) => packSwif(c.sizes, r)), c.packed.map(bytes));
    assert.deepEqual(repair.map((r, j) => packSwif(c.sizes, r, j)), c.packed_indexed.map(bytes));
  });
}

interface CoefsBlock { name: string; k: number; m: number; sizes: number[]; objects: string[]; repair: string[];
  repair_objects: string[] }
for (const b of coefsVectors.blocks as CoefsBlock[]) {
  test(`swif-coefs-vectors.json blocks ${b.name}: repair and repair objects`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 3d690a3).
    const lay = layoutBlock(b.sizes, SYMBOL_SIZE);
    assert.equal(lay.k, b.k);
    const repair = encodeSwif(toSymbols(lay, b.objects.map(bytes)), b.m);
    assert.deepEqual(repair, b.repair.map(bytes));
    assert.deepEqual(repair.map((r, j) => packSwif(b.sizes, r, j)), b.repair_objects.map(bytes));
  });
}

interface DecodeCase { name: string; missing_symbols: number[]; repair_available: number[]; expect: "ok" | "fail";
  lost_objects?: number[] }
interface SwifBlock { name: string; k: number; m: number; symbol_size: number; sizes: number[]; objects: string[];
  repair_objects: string[]; cases: DecodeCase[] }
const swifBlocks: SwifBlock[] = swifVectors.blocks;

for (const b of swifBlocks) {
  test(`swif-vectors.json ${b.name}: the encoder gives the repair objects`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 3d690a3).
    const lay = layoutBlock(b.sizes, b.symbol_size);
    assert.equal(lay.k, b.k);
    const repair = encodeSwif(toSymbols(lay, b.objects.map(bytes)), b.m);
    const wire = b.repair_objects.map(bytes);
    wire.forEach((p, j) => assert.deepEqual(p, packSwif(b.sizes, repair[j], p[0] & INDEXED ? j : null), `repair ${j}`));
  });
}

test("encoder: repair symbol j doesn't depend on m; with k = 1 it is coef(j, 0) * source[0]", () => {
  const source = Array.from({ length: 20 }, (_, i) => Uint8Array.from({ length: 50 }, (_, p) => (i * 31 + p * 7 + 1) & 0xff));
  const big = encodeSwif(source, 30);
  for (const m of [0, 1, 3, 7, 19]) assert.deepEqual(encodeSwif(source, m), big.slice(0, m));
  const one = encodeSwif([source[3]], 4);
  one.forEach((r, j) => assert.deepEqual(r, source[3].map((x) => mul(swifCoef(j, 0), x)), `j=${j}`));
});

test("encoder: bad parameters throw", () => {
  const s = new Uint8Array(4);
  assert.throws(() => encodeSwif([], 1), RangeError);
  assert.throws(() => encodeSwif([s], -1), RangeError);
  assert.throws(() => encodeSwif([s], 1.5), RangeError);
  assert.throws(() => encodeSwif(Array(200).fill(s), 57), RangeError);
  assert.throws(() => encodeSwif([s, new Uint8Array(5)], 1), RangeError);
  assert.equal(encodeSwif(Array(255).fill(s), 1).length, 1);
});
