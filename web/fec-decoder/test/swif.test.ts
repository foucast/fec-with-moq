// The random linear code of codec 3: TinyMT32 against RFC 8682 Section 2.3 and the reference
// outputs in swif-coefs-vectors.json; the coding coefficients against the same file, their prefix
// property and that none is 0.
//
//   node --test test/swif.test.ts

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { MAX_REPAIR_KEY, swifCoef, swifCoefs } from "../src/swif.ts";
import { TinyMT32 } from "../src/tinymt32.ts";

const load = (f: string) => JSON.parse(readFileSync(new URL(f, import.meta.url), "utf8"));
const coefsVectors = load("./swif-coefs-vectors.json");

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
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py.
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
    // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py.
    assert.deepEqual(Array.from(swifCoefs(c.key, c.k)), c.coefficients);
    if (c.key < 256) assert.deepEqual(Array.from({ length: c.k }, (_, i) => swifCoef(c.key, i)), c.coefficients);
  });
}

test("swif-coefs-vectors.json coefficients: a shorter k is a prefix of the same key's longest row", () => {
  // The vectors are generated from the Python reference implementation (fecmoq) by scripts/fec_swif_vectors.py.
  const keys = [...new Set(coefCases.map((c) => c.key))];
  for (const key of keys) {
    const rows = coefCases.filter((c) => c.key === key);
    const longest = rows.reduce((a, b) => (b.k > a.k ? b : a));
    for (const r of rows) assert.deepEqual(r.coefficients, longest.coefficients.slice(0, r.k), `key ${key}, k = ${r.k}`);
    assert.equal(rows.flatMap((r) => r.coefficients).every((c) => c !== 0), true, `key ${key}`);
  }
});

test("coefficients: every row of the 256 x 256 table is the same key's row, with no 0", () => {
  for (let j = 0; j < 256; j++) {
    const row = swifCoefs(j, 256);
    for (let i = 0; i < 256; i++) {
      assert.notEqual(row[i], 0, `j=${j}, i=${i}`);
      if (swifCoef(j, i) !== row[i]) assert.fail(`j=${j}, i=${i}: table ${swifCoef(j, i)}, row ${row[i]}`);
    }
    for (const k of [1, 2, 17, 130, 255]) assert.deepEqual(swifCoefs(j, k), row.subarray(0, k), `j=${j}, k = ${k}`);
  }
});

test("coefficients: no 0 for the larger repair keys either", () => {
  for (const key of [256, 1000, 4096, 40000, MAX_REPAIR_KEY]) {
    assert.equal(swifCoefs(key, 256).every((c) => c !== 0), true, `key ${key}`);
  }
});

test("coefficients: out-of-range keys, k and indices are refused", () => {
  for (const key of [-1, MAX_REPAIR_KEY + 1, 0.5]) assert.throws(() => swifCoefs(key, 1), RangeError);
  for (const k of [-1, 257, 1.5]) assert.throws(() => swifCoefs(0, k), RangeError);
  for (const [j, i] of [[256, 0], [0, 256], [-1, 0], [0, -1], [0.5, 0]]) assert.throws(() => swifCoef(j, i), RangeError);
  assert.equal(swifCoefs(0, 0).length, 0);
});
