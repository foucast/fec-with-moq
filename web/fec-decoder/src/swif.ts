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
//
// Decoding solves only for the e erased source symbols. The code is not MDS: e repair symbols can be
// linearly dependent on the erased columns, so every repair symbol received may be used. They are
// taken in ascending repair key, and each one whose coefficients on the erased columns are independent
// of those already kept is kept, until e are kept. Then, as for codec 2, the syndrome
// s = repair + C[R, known] * known gives missing = inverse(C[R, missing]) * s. When the repair
// symbols received do not determine every erased symbol, decoding fails and waits for more repair.

import type { Result } from "./decoder.ts";
import { MAX_N } from "./encoder.ts";
import { inv, invertMatrix, mul, mulAddInto } from "./gf256.ts";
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

/** The coefficient row of the repair symbol with this repair key, for source columns 0..k-1. */
function coefRow(key: number, k: number): Uint8Array {
  return key < MAX_N ? coefTable().subarray(key * MAX_N, key * MAX_N + k) : swifCoefRow(key, k);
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

/**
 * Recover all k source symbols from those received plus repair symbols (global repair index ->
 * symbol). Fails, without throwing, when the repair symbols received do not determine every missing
 * source symbol; throws only when the symbols don't all have the same length.
 */
export function recoverSymbolsSwif(
  k: number,
  source: Map<number, Uint8Array>,
  repair: Map<number, Uint8Array>,
): Result<Uint8Array[]> {
  if (!Number.isInteger(k) || k < 1 || k > MAX_N) throw new RangeError(`need 1 <= k <= ${MAX_N}; got ${k}`);
  const missing: number[] = [];
  const known: number[] = [];
  for (let c = 0; c < k; c++) (source.has(c) ? known : missing).push(c);
  const n = (source.get(known[0]) ?? repair.values().next().value)?.length;
  for (const c of known) if (source.get(c)!.length !== n) throw new RangeError("symbols must have equal length");
  for (const s of repair.values()) if (s.length !== n) throw new RangeError("symbols must have equal length");
  const e = missing.length;
  if (e === 0) return { ok: true, value: known.map((c) => source.get(c)!) };
  const keys = [...repair.keys()].sort((a, b) => a - b);
  if (keys.length < e) return { ok: false, reason: `${e} source symbols missing, only ${keys.length} repair symbols` };
  if (keys.some((j) => !Number.isInteger(j) || j < 0 || j > MAX_REPAIR_KEY)) {
    return { ok: false, reason: `repair index outside 0..${MAX_REPAIR_KEY}` };
  }

  // keep, in ascending key, each repair symbol that is independent on the missing columns; echelon
  // holds the kept rows reduced, pivot[r] the column of row r's leading 1
  const rows: number[] = [];
  const echelon: Uint8Array[] = [];
  const pivot: number[] = [];
  for (const j of keys) {
    if (rows.length === e) break;
    const full = coefRow(j, k);
    const v = Uint8Array.from(missing, (c) => full[c]);
    echelon.forEach((r, i) => {
      const f = v[pivot[i]];
      if (f) for (let x = 0; x < e; x++) v[x] ^= mul(f, r[x]);
    });
    const p = v.findIndex((x) => x !== 0);
    if (p < 0) continue;
    const s = inv(v[p]);
    for (let x = 0; x < e; x++) v[x] = mul(v[x], s);
    echelon.push(v);
    pivot.push(p);
    rows.push(j);
  }
  if (rows.length < e) {
    return { ok: false, reason: `${e} source symbols missing, the ${keys.length} repair symbols determine only ${rows.length}` };
  }

  // e x e block of the kept rows on the missing columns, inverted
  const sq = new Uint8Array(e * e);
  rows.forEach((j, r) => {
    const full = coefRow(j, k);
    missing.forEach((c, m) => (sq[r * e + m] = full[c]));
  });
  const invSq = invertMatrix(sq, e);
  if (!invSq) return { ok: false, reason: "singular matrix (cannot happen for independent rows)" };

  // syndrome: repair + C[R, known] * known
  const syn = rows.map((j) => {
    const full = coefRow(j, k);
    const s = Uint8Array.from(repair.get(j)!);
    for (const c of known) mulAddInto(s, source.get(c)!, full[c]);
    return s;
  });

  // missing = inverse * syndrome
  const out = new Map<number, Uint8Array>();
  missing.forEach((c, m) => {
    const x = new Uint8Array(n!);
    for (let r = 0; r < e; r++) mulAddInto(x, syn[r], invSq[m * e + r]);
    out.set(c, x);
  });
  const all: Uint8Array[] = [];
  for (let c = 0; c < k; c++) all.push(source.get(c) ?? out.get(c)!);
  return { ok: true, value: all };
}
