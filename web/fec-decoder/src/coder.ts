// The FEC code a block's codec id selects (wire.ts): 2 = the Cauchy Reed-Solomon code of ISA-L,
// 3 = the random linear code of RFC 8681 (SWiF). The two produce different repair bytes from the same
// source symbols, so a block is decoded only with the code its repair objects name.

import type { Result } from "./decoder.ts";
import { recoverSymbols } from "./decoder.ts";
import { encode } from "./encoder.ts";
import { encodeSwif, recoverSymbolsSwif } from "./swif.ts";
import { CODEC_ISAL, CODEC_SWIF } from "./wire.ts";

export interface Coder {
  /** The m repair symbols of a block of equal-length source symbols; repair symbol j is global repair index j. */
  encode(source: Uint8Array[], m: number): Uint8Array[];
  /** All k source symbols from those received plus repair symbols by global repair index. */
  recover(k: number, source: Map<number, Uint8Array>, repair: Map<number, Uint8Array>): Result<Uint8Array[]>;
}

export function hasCoder(codec: number): boolean {
  return codec === CODEC_ISAL || codec === CODEC_SWIF;
}

/** The encoder and decoder of a codec id; throws on an id with no coder here. */
export function coderFor(codec: number): Coder {
  switch (codec) {
    case CODEC_ISAL: return { encode, recover: recoverSymbols };
    case CODEC_SWIF: return { encode: encodeSwif, recover: recoverSymbolsSwif };
    default: throw new RangeError(`no coder for repair codec id ${codec}`);
  }
}
