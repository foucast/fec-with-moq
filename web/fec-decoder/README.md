# fec-decoder

A small TypeScript decoder for FEC repair objects, for a browser player, and the matching encoder,
for a publisher, for two codes over GF(2^8): the systematic Cauchy Reed-Solomon code of ISA-L, byte for
byte with ISA-L's (codec 2, the default), and the random linear code of RFC 8681 (SWiF, codec 3). It
also parses and packs the repair-object wire format, and holds the three-track catalog's block
schedule and catalog. No runtime dependencies; the TypeScript toolchain only for type-checking and
building.

**What it is:** the decoder, the encoder, and their unit tests/timings. Nothing here receives MoQ objects. The FEC stage in our Playa fork ([foucast/moq-playa](https://github.com/foucast/moq-playa), branch `fec-with-moq-v2`) uses it; our Shaka Player fork's will too (not yet published).

## The codes it decodes

- GF(2^8), polynomial 0x11d (`src/gf256.ts`), for both codes.
- Codec 2, systematic Cauchy code: repair symbol j of a block with k source symbols is matrix row k + j, with
  coefficient `gf_inv((k + j) XOR c)` for source column c, as ISA-L's `gf_gen_cauchy1_matrix`
  (`src/decoder.ts`). Row k + j depends only on (j, k), so a symbol doesn't depend on how many repair
  symbols were generated.
- SPAN layout: a block's objects back to back, cut into k = ceil(total / 1100) symbols, last one
  zero-padded; a lost object erases every symbol it touches (`src/layout.ts`).
- Codec 3, the random linear code of RFC 8681 with one encoding window per block (`src/swif.ts`):
  repair symbol j is the sum over source columns i of coef(j, i)·source[i]. The repair key of repair
  symbol j is j itself, the global repair index; it is implied by the index and not sent. coef(j, i)
  is drawn from TinyMT32 (RFC 8682, `src/tinymt32.ts`) seeded with the key: the low byte of the next
  32-bit output for each column i = 0..k-1, drawn again while it is 0 (RFC 8681 Sections 3.5-3.6). A
  coefficient depends only on (j, i), so a shorter block uses a prefix of the same row.
- Repair object: `codec:u8 | n_objects:u8 | size[i]:u16 … | [index:u16 if codec & 0x80] | symbol`,
  big-endian; codec 2 = ISA-L, codec 3 = the RFC 8681 code in this format, without RFC 8681's Repair
  FEC Payload ID (`src/wire.ts`). Source symbols sent as datagrams
  use the same format with the block's codec. The codes produce different repair bytes, so a block is
  decoded only with the code its repair objects name; objects of the removed zfec coder (codec 1, reserved), unknown ids and a block
  that mixes codecs are refused.
- Decoding solves only for the e erased source symbols: syndrome = repair + C[R, known]·known, then
  missing = C[R, missing]⁻¹·syndrome. Codec 2 takes the e lowest-indexed repair symbols received; any
  e will do. Codec 3 is not MDS, so e repair symbols can fail to determine the erased symbols (from
  two erasures up, about 1 time in 255): it goes through every repair symbol received in ascending
  index and keeps each one independent of those kept on the erased columns, until e are kept. A block
  that doesn't decode is `{ok: false, reason}`, no throw: wait for more repair.

## API

```ts
import { decodeBlock, recoverSymbols } from "./src/decoder.ts";
import { parseRepairObject } from "./src/wire.ts";

// objects: source objects received (index in block -> bytes); repair: global repair index -> repair
// object as received (the MoQ object id, or the index an INDEXED object carries).
const r = decodeBlock({ sizes, objects, repair });   // decoded with the code the repair objects name
if (r.ok) use(r.value);            // every object of the block
```

`sizes` comes from any repair object of the block (`parseRepairObject(p).sizes`).

`coderFor(codec)` (`src/coder.ts`) gives a codec's `{encode, recover}`: `encode` and `recoverSymbols`
for codec 2, `encodeSwif` and `recoverSymbolsSwif` (`src/swif.ts`) for codec 3; it throws on any other
id, and `hasCoder(codec)` says which ids have one. `recover(k, source, repair)` works on symbols (index
-> symbol), as `recoverSymbols` does.

The encoder (`src/encoder.ts`) gives raw repair symbols, no layout or wire header, so it doesn't
depend on how they are sent:

```ts
import { encode, IncrementalEncoder } from "./src/encoder.ts";
import { layoutBlock, toSymbols } from "./src/layout.ts";

const lay = layoutBlock(objects.map((o) => o.length));
const repair = encode(toSymbols(lay, objects), m);   // repair[j] = global repair index j, for any m

const enc = new IncrementalEncoder(k, m, 1100);      // parity as each source symbol is produced
enc.add(i, symbol);                                  // any order; then enc.repair()
```

`packRepairObject(sizes, symbol, codec = CODEC_ISAL, index = null)` (codec 2 or 3) (`src/wire.ts`) is the inverse of `parseRepairObject`: an `index` gives the INDEXED form; bad sizes, index or codec, or more than 1152 B, throw `RangeError`.

`src/schedule.ts` is the three-track catalog's block schedule: `rungSlices` (each rung's slice of the global repair indices, round(k × fraction) half to even, at least one), `address` and `repairAddress` (a symbol's group and object, `blocksPerGroup` blocks per group, object q × 256 + j), and the GOP cut as `cutBlocks`. `sourceObjects(b, objects, bpg, codec = 2)` and `repairObjects(b, slice, sizes, repair, bpg, codec = 2)` give each datagram's group, object, group start and payload, with the code's codec on every one. Checked against `test/schedule-vectors.json` and Playa's `locate()`.

`src/catalog.ts` is the MSF draft-02 three-track catalog (plain LOC track, `x-fec-source`, `x-fec-repair` rungs, the FEC parameters in `packagingMetadata`): `catalog(media, opts)` gives the object and `catalogJson(media, opts)` the exact bytes the publisher sends. `opts.coder` is `isal` (default: `scheme` `rs-cauchy-gf256`, `codec` 2) or `swif` (`scheme` `rlc-gf256`, `codec` 3); `scheme` goes in `x-fec` and `packagingMetadata`, `codec` in `x-fec` only. `xFecCodec(x)` reads the codec a receiver decodes with from an `x-fec` object: the scheme must be a known one, a missing codec counts as 2, `rlc-gf256` needs codec 3, and the codec must be a number; anything else is `undefined`. Those bytes use `", "` and `": "` separators, escape non-ASCII as `\uXXXX`, and write `framerate`, `blockSeconds` and `rungFractions` as floats (`60.0`); the frame rate is rounded to 3 decimals half to even (`roundHalfEvenTo`) and `packagingMetadata`'s numbers use `%g` (`formatG`). Checked byte for byte against `test/catalog-vectors.json` and with Playa's `fecInfoFromCatalog`.

## Tests

```sh
npm install                        # typescript, @types/node
npm run typecheck
npm test                           # node --test (Node >= 23.6 runs .ts directly)
```

The tests run against reference vectors in `test/`, generated from the Python reference implementation (fecmoq) by the `scripts/*_vectors.py` generators at the repository root (each file's `generator` field names its script, and its `codec` field the code):

- `vectors.json`: blocks k = 5, 20 and two larger blocks (k = 125 and 129, 57 repair symbols = three
  rungs of 19), each with: no loss, random erasures, maximum erasure (e = m), too many erasures
  (e = m + 1), too few repair symbols, lost whole objects (with rung 1 only and with all rungs), plus
  a plain (1126 B) and an INDEXED (1128 B) repair object for exact wire parsing. Every decodable case
  must come back byte-identical to the original objects, and every undecodable case must fail cleanly.
- `media-vectors.json`, `media-vectors-gop120.json`: real AV1 frames as LOC objects, in blocks that
  are whole GOPs and in 12-frame blocks of a 120-frame GOP, rebuilt after erasures
  (`test/media.test.ts`).
- `encoder-vectors.json`: the encoder's edges: k = 1, m = 0, k + m = 256, 1-byte and 1099-byte
  symbols, a padded last symbol, 255 objects, a 65535 B object.
- Codec 3 (foucast/fec-with-moq `58c72d1`): `swif-coefs-vectors.json` (TinyMT32 outputs, the
  coefficients for keys 0, 1, 2, 255 and 1000 with k up to 256, three encoded blocks), `swif-encoder-vectors.json`
  (the encoder's edges, as for codec 2) and `swif-vectors.json` (blocks k = 5, 20, 125 and 129 with
  the same kinds of decode cases as `vectors.json`, and a plain and an INDEXED codec 3 repair object).

`test/encoder.test.ts` re-encodes every block of those vectors and compares each repair symbol byte
for byte with ISA-L's, then round-trips encoded blocks through the decoder with up to m symbols lost.
`test/wire.test.ts` compares `packRepairObject` with the reference objects, plain and INDEXED, byte
for byte, and takes a block from objects to repair objects and back. `test/schedule.test.ts` and
`test/catalog.test.ts` check the schedule and the catalog against `schedule-vectors.json` and
`catalog-vectors.json`; the codec 3 catalog is the reference one with its scheme and codec, which was
compared once with the Python catalog for codec 3.

`test/swif.test.ts` checks TinyMT32 against RFC 8682 Section 2.3 and the coefficients against RFC 8681
Appendix A, the encoder and the decoder byte for byte against the codec 3 vectors, three cases on a
k = 125 block where exactly e repair symbols fail and e + 1 succeed (each confirmed once with the
Python decoder), and a seeded fuzz of the failure rate (about 1 in 255 with exactly e from two
erasures up, never with e + 2). `test/coder.test.ts` checks the dispatch: each codec decoded with its
own code, mixed and unknown codecs refused, INDEXED repair placed by its index.

## Timing

`npm run bench` (Node) and `bench/bench.html` + `bench/bench_browser.py` (headless browser via
Playwright; serve this directory, after `tsc`). Both time `recoverSymbols` on the first k = 125 block
with e erased source symbols, 30 repetitions, after checking the result byte for byte.

Cost grows roughly as e × k × 1100 byte operations (syndrome) plus e² × 1100 (solve); plain JS with a 256-entry multiplication row per coefficient, no SIMD. The bench times codec 2 only.

## Licence of the codec 3 code

`src/tinymt32.ts` and the coefficient draw in `src/swif.ts` follow the code components of RFC 8682 and
RFC 8681 and the SWiF Codec (`vendor/swif-codec`), under the Simplified BSD licence; see `NOTICE`.
