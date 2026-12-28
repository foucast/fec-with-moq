// The random linear code of codec 3: TinyMT32 against RFC 8682 Section 2.3 and the reference
// outputs in swif-coefs-vectors.json; the coding coefficients against the same file, their prefix
// property and that none is 0; the encoder against swif-encoder-vectors.json and the blocks of the
// other two files, byte for byte; the decoder against every decode case of swif-vectors.json, three
// cases on its block 0 where exactly e repair symbols fail and e + 1 succeed (each confirmed once with
// the Python reference decoder), and a seeded fuzz of the failure rate.
//
// swif-coefs-vectors.json holds 30 coefficient cases (keys 0, 1, 2, 255, 1000; k up to 256). The generator
// copies native/golden/swif_coefs.json, 20 cases (keys 0 to 3, k up to 130), which agree on the 15 cases
// both have.
//
//   node --test test/swif.test.ts

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { MAX_N } from "../src/encoder.ts";
import { mul } from "../src/gf256.ts";
import { availableSymbols, fromSymbols, layoutBlock, SYMBOL_SIZE, toSymbols } from "../src/layout.ts";
import { encodeSwif, MAX_REPAIR_KEY, recoverSymbolsSwif, swifCoef, swifCoefRow } from "../src/swif.ts";
import { TinyMT32 } from "../src/tinymt32.ts";
import { CODEC_SWIF, INDEXED, packRepairObject, parseRepairObject } from "../src/wire.ts";

const load = (f: string) => JSON.parse(readFileSync(new URL(f, import.meta.url), "utf8"));
const bytes = (s: string) => new Uint8Array(Buffer.from(s, "base64"));
const coefsVectors = load("./swif-coefs-vectors.json");
const encoderVectors = load("./swif-encoder-vectors.json");
const swifVectors = load("./swif-vectors.json");

// Symbol lists compared symbol by symbol: on a mismatch the message names the first differing symbol
// and byte, instead of a diff of whole blocks.
function sameSymbols(actual: Uint8Array[], expected: Uint8Array[], what = "") {
  assert.equal(actual.length, expected.length, `${what} symbol count`);
  actual.forEach((a, i) => {
    if (a.length !== expected[i].length) assert.fail(`${what} symbol ${i}: ${a.length} B, expected ${expected[i].length} B`);
    const p = a.findIndex((x, q) => x !== expected[i][q]);
    if (p >= 0) assert.fail(`${what} symbol ${i}, byte ${p}: ${a[p]}, expected ${expected[i][p]}`);
  });
}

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
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 58c72d1).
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
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 58c72d1).
    assert.deepEqual(Array.from(swifCoefRow(c.key, c.k)), c.coefficients);
    if (c.key < 256) assert.deepEqual(Array.from({ length: c.k }, (_, i) => swifCoef(c.key, i)), c.coefficients);
  });
}

test("coefficients: for every key of swif-coefs-vectors.json, a shorter k is a prefix of the longest row", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 58c72d1).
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

// A codec 3 repair object, plain or INDEXED.
function packSwif(sizes: number[], symbol: Uint8Array, index: number | null = null): Uint8Array {
  return packRepairObject(sizes, symbol, CODEC_SWIF, index);
}

interface EncoderCase { name: string; k: number; m: number; symbol_size: number; sizes: number[]; padding: number;
  objects: string[]; repair: string[]; packed: string[]; packed_indexed: string[] }
const encoderCases: EncoderCase[] = encoderVectors.cases;

test("swif-encoder-vectors.json: codec swif, and the edge cases are there", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_encoder_vectors.py (foucast/fec-with-moq 58c72d1).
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
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_encoder_vectors.py (foucast/fec-with-moq 58c72d1).
    const lay = layoutBlock(c.sizes, c.symbol_size);
    assert.equal(lay.k, c.k);
    assert.equal(lay.k * c.symbol_size - c.sizes.reduce((a, s) => a + s, 0), c.padding);
    const repair = encodeSwif(toSymbols(lay, c.objects.map(bytes)), c.m);
    sameSymbols(repair, c.repair.map(bytes), "repair");
    sameSymbols(repair.map((r) => packSwif(c.sizes, r)), c.packed.map(bytes), "packed");
    sameSymbols(repair.map((r, j) => packSwif(c.sizes, r, j)), c.packed_indexed.map(bytes), "packed_indexed");
  });
}

interface CoefsBlock { name: string; k: number; m: number; sizes: number[]; objects: string[]; repair: string[];
  repair_objects: string[] }
for (const b of coefsVectors.blocks as CoefsBlock[]) {
  test(`swif-coefs-vectors.json blocks ${b.name}: repair and repair objects`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py (foucast/fec-with-moq 58c72d1).
    const lay = layoutBlock(b.sizes, SYMBOL_SIZE);
    assert.equal(lay.k, b.k);
    const repair = encodeSwif(toSymbols(lay, b.objects.map(bytes)), b.m);
    sameSymbols(repair, b.repair.map(bytes), "repair");
    sameSymbols(repair.map((r, j) => packSwif(b.sizes, r, j)), b.repair_objects.map(bytes), "repair_objects");
  });
}

interface DecodeCase { name: string; missing_symbols: number[]; repair_available: number[]; expect: "ok" | "fail";
  lost_objects?: number[] }
interface SwifBlock { name: string; k: number; m: number; symbol_size: number; sizes: number[]; objects: string[];
  repair_objects: string[]; cases: DecodeCase[] }
const swifBlocks: SwifBlock[] = swifVectors.blocks;

for (const b of swifBlocks) {
  test(`swif-vectors.json ${b.name}: the encoder gives the repair objects`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 58c72d1).
    const lay = layoutBlock(b.sizes, b.symbol_size);
    assert.equal(lay.k, b.k);
    const repair = encodeSwif(toSymbols(lay, b.objects.map(bytes)), b.m);
    const wire = b.repair_objects.map(bytes);
    sameSymbols(wire, wire.map((p, j) => packSwif(b.sizes, repair[j], p[0] & INDEXED ? j : null)), "repair_objects");
  });
}

test("encoder: repair symbol j doesn't depend on m; with k = 1 it is coef(j, 0) * source[0]", () => {
  const source = Array.from({ length: 20 }, (_, i) => Uint8Array.from({ length: 50 }, (_, p) => (i * 31 + p * 7 + 1) & 0xff));
  const big = encodeSwif(source, 30);
  for (const m of [0, 1, 3, 7, 19]) sameSymbols(encodeSwif(source, m), big.slice(0, m), `m = ${m}`);
  const one = encodeSwif([source[3]], 4);
  sameSymbols(one, one.map((_, j) => source[3].map((x) => mul(swifCoef(j, 0), x))), "k = 1");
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

// The symbol and global repair index of a codec 3 repair object (MoQ object id j when not INDEXED).
function unpackSwif(p: Uint8Array, j: number): [number, Uint8Array] {
  const r = parseRepairObject(p);
  assert.equal(r.codec, CODEC_SWIF);
  return [r.index ?? j, r.symbol];
}

function decodeCase(b: SwifBlock, missing: number[], available: number[]) {
  const lay = layoutBlock(b.sizes, b.symbol_size);
  const symbols = toSymbols(lay, b.objects.map(bytes));
  const wire = new Map(b.repair_objects.map((p, j) => unpackSwif(bytes(p), j)));
  const source = new Map<number, Uint8Array>();
  symbols.forEach((s, i) => { if (!missing.includes(i)) source.set(i, s); });
  const repair = new Map(available.map((j) => [j, wire.get(j)!]));
  return { lay, symbols, res: recoverSymbolsSwif(lay.k, source, repair) };
}

for (const b of swifBlocks) for (const [n, c] of b.cases.entries()) {
  test(`swif-vectors.json ${b.name} case ${n} (${c.name}): ${c.expect}`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 58c72d1).
    const { lay, symbols, res } = decodeCase(b, c.missing_symbols, c.repair_available);
    if (c.lost_objects) {
      const received = new Map(b.objects.map((o, i) => [i, bytes(o)] as const).filter(([i]) => !c.lost_objects!.includes(i)));
      const have = availableSymbols(lay, received);
      assert.deepEqual([...symbols.keys()].filter((i) => !have.has(i)), c.missing_symbols);
    }
    assert.equal(res.ok ? "ok" : "fail", c.expect, res.ok ? "" : res.reason);
    if (res.ok) {
      sameSymbols(res.value, symbols, "recovered");
      sameSymbols(fromSymbols(lay, res.value), b.objects.map(bytes), "objects");
    }
  });
}

interface WireCase { name: string; object: string; codec: number; indexed: boolean; n_objects: number; sizes: number[];
  index: number | null; symbol: string; length: number }
for (const w of swifVectors.wire as WireCase[]) {
  test(`swif-vectors.json wire ${w.name}: parseRepairObject reads the codec 3 layout, packRepairObject writes it again`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 58c72d1).
    const p = bytes(w.object);
    assert.equal(p.length, w.length);
    assert.equal(w.codec, CODEC_SWIF);
    assert.equal(p[1], w.n_objects);
    const r = parseRepairObject(p);
    assert.deepEqual({ ...r, symbol: [] }, { codec: CODEC_SWIF, indexed: w.indexed, sizes: w.sizes, index: w.index, symbol: [] });
    sameSymbols([r.symbol], [bytes(w.symbol)], "symbol");
    sameSymbols([packRepairObject(r.sizes, r.symbol, r.codec, r.index)], [p], "object");
  });
}

// arm-B block 0 of swif-vectors.json (k = 125): the lowest e repair symbols are dependent on the missing
// columns, so exactly e fail and e + 1 succeed. Each outcome was confirmed once with the Python
// reference decoder (fecmoq SwifCoder.decode, foucast/fec-with-moq 58c72d1).
const HARDER: [missing: number[], fail: number[], ok: number[]][] = [
  [[91, 123], [0, 1], [0, 1, 2]],
  [[20, 22, 24, 29, 34, 83], [0, 1, 2, 3, 4, 5], [0, 1, 2, 3, 4, 5, 6]],
  [[22, 46, 64, 101, 122], [0, 1, 2, 3, 4], [0, 1, 2, 3, 4, 5]],
];
for (const [missing, fail, ok] of HARDER) {
  test(`swif-vectors.json arm-B block 0, lost ${missing}: repair 0..${fail.length - 1} fail, 0..${ok.length - 1} succeed`, () => {
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_vectors.py (foucast/fec-with-moq 58c72d1).
    const b = swifBlocks[2];
    assert.equal(b.k, 125);
    const bad = decodeCase(b, missing, fail).res;
    assert.equal(bad.ok, false);
    const good = decodeCase(b, missing, ok);
    assert.ok(good.res.ok, good.res.ok ? "" : good.res.reason);
    sameSymbols(good.res.value, good.symbols, "recovered");
  });
}

// deterministic bytes (xorshift32), so a failure reproduces
function rand(seed: number) {
  let x = seed >>> 0 || 1;
  const next = () => ((x ^= x << 13), (x ^= x >>> 17), (x ^= x << 5), x >>> 0);
  const int = (n: number) => next() % n;
  const pick = (n: number, from: number) => {
    const s = new Set<number>();
    while (s.size < n) s.add(int(from));
    return [...s];
  };
  return { int, pick, bytes: (n: number) => Uint8Array.from({ length: n }, () => next() & 0xff) };
}

function trial(r: ReturnType<typeof rand>, k: number, e: number, extra: number[]) {
  const source = Array.from({ length: k }, () => r.bytes(8));
  const m = Math.min(MAX_N - k, 2 * (e + Math.max(...extra)));
  const missing = r.pick(e, k);
  const keys = r.pick(e + Math.max(...extra), m);
  const repair = encodeSwif(source, m);
  const src = new Map(source.map((s, i) => [i, s] as const).filter(([i]) => !missing.includes(i)));
  return extra.map((x) => {
    const res = recoverSymbolsSwif(k, src, new Map(keys.slice(0, e + x).map((j) => [j, repair[j]])));
    if (res.ok) sameSymbols(res.value, source, `k=${k} missing ${missing} keys ${keys.slice(0, e + x)}`);
    return res.ok;
  });
}
test("fuzz: one missing symbol and one repair symbol never fail", () => {
  const r = rand(1);
  for (let t = 0; t < 2000; t++) assert.deepEqual(trial(r, 1 + r.int(200), 1, [0]), [true]);
});

test("fuzz: with exactly e >= 2 repair symbols about 1 in 255 fail; ok always returns the data; e + 2 never fails", (t) => {
  const r = rand(2);
  let fails = 0;
  for (let t = 0; t < 10000; t++) {
    const k = 2 + r.int(199);
    const e = 2 + r.int(Math.min(k, 16) - 1);
    const [exact, , plus2] = trial(r, k, e, [0, 1, 2, 3]);
    if (!exact) fails++;
    assert.ok(plus2, `t=${t}: e + 2 failed`);
  }
  t.diagnostic(`${fails} failures in 10000 with exactly e`);
  assert.ok(fails >= 20 && fails <= 60, `${fails} failures in 10000`);
});

test("fuzz at large e (40 to 60): ok always returns the data, e + 2 never fails", () => {
  const r = rand(3);
  for (let t = 0; t < 300; t++) {
    const e = 40 + r.int(21);
    const k = e + r.int(MAX_N - 2 * e - 1);
    assert.equal(trial(r, k, e, [0, 2])[1], true, `t=${t}: k=${k} e=${e}, e + 2 failed`);
  }
});

test("decoder: data that doesn't decode is a failure, not an exception; bad lengths throw", () => {
  const source = Array.from({ length: 10 }, (_, i) => new Uint8Array(16).fill(i + 1));
  const repair = encodeSwif(source, 4);
  const src = new Map(source.slice(2).map((s, i) => [i + 2, s]));
  assert.equal(recoverSymbolsSwif(10, src, new Map()).ok, false);
  assert.equal(recoverSymbolsSwif(10, src, new Map([[0, repair[0]]])).ok, false);
  assert.equal(recoverSymbolsSwif(10, new Map(), new Map(repair.map((s, j) => [j, s]))).ok, false);
  assert.equal(recoverSymbolsSwif(10, src, new Map([[0, repair[0]], [70000, repair[1]]])).ok, false);
  assert.equal(recoverSymbolsSwif(10, src, new Map([[0, repair[0]], [-1, repair[1]]])).ok, false);
  const all = recoverSymbolsSwif(10, new Map(source.map((s, i) => [i, s])), new Map());
  assert.ok(all.ok);
  sameSymbols(all.value, source);
  assert.throws(() => recoverSymbolsSwif(10, src, new Map([[0, repair[0]], [1, new Uint8Array(15)]])), RangeError);
  assert.throws(() => recoverSymbolsSwif(10, new Map([...src, [9, new Uint8Array(15)]]), new Map()), RangeError);
  assert.throws(() => recoverSymbolsSwif(0, src, new Map()), RangeError);
  assert.throws(() => recoverSymbolsSwif(257, src, new Map()), RangeError);
});

test("decoder: a repair key above 255 is used with its own coefficient row", () => {
  const source = Array.from({ length: 3 }, (_, i) => new Uint8Array(4).fill(i + 7));
  for (const key of [255, 256, 1000]) {
    const sym = new Uint8Array(4);
    const row = swifCoefRow(key, 3);
    source.forEach((s, i) => { for (let p = 0; p < 4; p++) sym[p] ^= mul(row[i], s[p]); });
    const res = recoverSymbolsSwif(3, new Map([[0, source[0]], [2, source[2]]]), new Map([[key, sym]]));
    assert.ok(res.ok, `key ${key}`);
    sameSymbols(res.value, source);
  }
});

test("decoder: repair symbols are taken in ascending index, so a corrupted one beyond the e kept is not used", () => {
  const r = rand(5);
  const source = Array.from({ length: 30 }, () => r.bytes(16));
  const repair = encodeSwif(source, 6);
  repair[5] = repair[5].map((x) => x ^ 0x5a);
  const src = new Map(source.map((s, i) => [i, s] as const).filter(([i]) => i % 7 !== 0));
  const descending = new Map([5, 4, 3, 2, 1, 0].map((j) => [j, repair[j]]));
  const res = recoverSymbolsSwif(30, src, descending);
  assert.ok(res.ok);
  sameSymbols(res.value, source);
});
