// The random linear code of codec 3: TinyMT32 against RFC 8682 Section 2.3 and the reference
// outputs in swif-coefs-vectors.json.
//
//   node --test test/swif.test.ts

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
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
