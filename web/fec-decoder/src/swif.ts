// Codec 3: the random linear code over GF(2^8) of RFC 8681, one encoding window per block.
//
// Coding coefficients (RFC 8681 Section 3.6, m = 8, DT = 15 so that none is 0): TinyMT32 (RFC 8682)
// is seeded with the repair key, and source column i = 0..k-1 takes the low byte of the next 32-bit
// output (tinymt32_rand256, RFC 8681 Section 3.5), drawn again while that byte is 0.
// The repair key of repair symbol j is j itself, the block's global repair index (repair object id
// q*256 + j); it is implied by the index and not carried on the wire. A coefficient depends only on
// (key, i), so the coefficients of a shorter block are a prefix of the same row.
//
// Encoding (RFC 8681 Section 3.7.2): repair symbol j is the sum over source columns i of
// coef(j, i) * source[i], over the equal-length source symbols of the block's symbol layout. The code
// is systematic, so only the repair symbols are computed. On the wire a repair object carries codec 3.

import { MAX_N } from "./encoder.ts";
import { mulAddInto } from "./gf256.ts";
import { TinyMT32 } from "./tinymt32.ts";

/** Repair keys are 16-bit (RFC 8681 Section 4.1.3). */
export const MAX_REPAIR_KEY = 0xffff;

/** The coefficients of source columns 0..k-1 in the repair symbol with this repair key. */
export function swifCoefRow(repairKey: number, k: number): Uint8Array {
  if (!Number.isInteger(repairKey) || repairKey < 0 || repairKey > MAX_REPAIR_KEY) {
    throw new RangeError(`need 0 <= repair key <= ${MAX_REPAIR_KEY}; got ${repairKey}`);
  }
  if (!Number.isInteger(k) || k < 0 || k > MAX_N) {
    throw new RangeError(`need 0 <= k <= ${MAX_N}; got ${k}`);
  }
  const prng = new TinyMT32(repairKey);
  const row = new Uint8Array(k);
  for (let i = 0; i < k; i++) {
    let c: number;
    do c = prng.generateUint32() & 0xff; while (c === 0);
    row[i] = c;
  }
  return row;
}

/** COEFS[j * MAX_N + i] = swifCoefRow(j, MAX_N)[i], built on first use. */
let COEFS: Uint8Array | undefined;

function coefTable(): Uint8Array {
  if (!COEFS) {
    COEFS = new Uint8Array(MAX_N * MAX_N);
    for (let j = 0; j < MAX_N; j++) COEFS.set(swifCoefRow(j, MAX_N), j * MAX_N);
  }
  return COEFS;
}

/** Coefficient of source column i in repair symbol j; k + m <= 256 keeps both below 256. */
export function swifCoef(j: number, i: number): number {
  if (!Number.isInteger(j) || !Number.isInteger(i) || j < 0 || i < 0 || j >= MAX_N || i >= MAX_N) {
    throw new RangeError(`need 0 <= j, i < ${MAX_N}; got j=${j}, i=${i}`);
  }
  return coefTable()[j * MAX_N + i];
}

/** The coefficient row of repair symbol j, for source columns 0..k-1. */
function coefRow(j: number, k: number): Uint8Array {
  return coefTable().subarray(j * MAX_N, j * MAX_N + k);
}

/**
 * The m repair symbols of a block of k = source.length equal-length source symbols; repair symbol j
 * is global repair index j. Repair symbol j doesn't depend on m.
 */
export function encodeSwif(source: Uint8Array[], m: number): Uint8Array[] {
  const k = source.length;
  if (!Number.isInteger(m) || k < 1 || m < 0 || k + m > MAX_N) {
    throw new RangeError(`need 1 <= k and k + m <= ${MAX_N}; got k=${k}, m=${m}`);
  }
  const n = source[0].length;
  if (source.some((s) => s.length !== n)) throw new RangeError("source symbols must have equal length");
  return Array.from({ length: m }, (_, j) => {
    const row = coefRow(j, k);
    const out = new Uint8Array(n);
    for (let i = 0; i < k; i++) mulAddInto(out, source[i], row[i]);
    return out;
  });
}
