// TinyMT32, the pseudorandom number generator of RFC 8682 (Section 2.1), with the parameter set that
// RFC 8682 fixes and that RFC 8681 (Section 3.5) uses to draw the coding coefficients.
// The state is four unsigned 32-bit words: Math.imul does the 32-bit product and >>> 0 brings every
// result back to [0, 2^32).

const MAT1 = 0x8f7011ee;
const MAT2 = 0xfc78ff1f;
const TMAT = 0x3793fdff;
const SH0 = 1;
const SH1 = 10;
const SH8 = 8;
const MASK = 0x7fffffff;
const MIN_LOOP = 8;
const PRE_LOOP = 8;

export class TinyMT32 {
  private s0: number;
  private s1: number;
  private s2: number;
  private s3: number;

  /** tinymt32_init: the state for a 32-bit seed, after the 8 warm-up rounds. */
  constructor(seed: number) {
    if (!Number.isInteger(seed) || seed < 0 || seed > 0xffffffff) {
      throw new RangeError(`TinyMT32 seed must be an unsigned 32-bit integer; got ${seed}`);
    }
    const st = [seed >>> 0, MAT1, MAT2, TMAT];
    for (let i = 1; i < MIN_LOOP; i++) {
      const p = st[(i - 1) & 3];
      st[i & 3] = (st[i & 3] ^ (i + Math.imul(1812433253, p ^ (p >>> 30)))) >>> 0;
    }
    this.s0 = st[0];
    this.s1 = st[1];
    this.s2 = st[2];
    this.s3 = st[3];
    for (let i = 0; i < PRE_LOOP; i++) this.nextState();
  }

  /** tinymt32_generate_uint32: the next output, in [0, 2^32). */
  generateUint32(): number {
    this.nextState();
    return this.temper();
  }

  private nextState(): void {
    let x = ((this.s0 & MASK) ^ this.s1 ^ this.s2) >>> 0;
    let y = this.s3;
    x = (x ^ (x << SH0)) >>> 0;
    y = (y ^ (y >>> SH0) ^ x) >>> 0;
    this.s0 = this.s1;
    this.s1 = this.s2;
    this.s2 = (x ^ (y << SH1)) >>> 0;
    this.s3 = y;
    if (y & 1) {
      this.s1 = (this.s1 ^ MAT1) >>> 0;
      this.s2 = (this.s2 ^ MAT2) >>> 0;
    }
  }

  private temper(): number {
    const t1 = (this.s0 + (this.s2 >>> SH8)) >>> 0;
    let t0 = (this.s3 ^ t1) >>> 0;
    if (t1 & 1) t0 = (t0 ^ TMAT) >>> 0;
    return t0;
  }
}
