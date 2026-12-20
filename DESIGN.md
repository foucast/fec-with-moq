# Design: FEC with MoQ tracks

This describes how FEC with MoQ uses MoQT: which tracks exist, how objects map onto streams and datagrams, and what a receiver does with them. It is about the design, not the code. The code that implements it is in `src/fecmoq/` (mostly `moq.py`, `symbols.py` and `wire.py`).

## The constraint

The relay is unmodified and never learns that FEC exists. Everything here uses ordinary MoQT: tracks, SUBSCRIBE, FETCH, subgroup streams and datagrams. There is no MoQT extension and no new object mapping, and the FEC metadata travels inside object payloads. A relay that can forward and cache tracks can carry FEC with MoQ.

## Tracks

One namespace (`fecmoq` by default) holds:

1. **The source track** (`src`): the media objects themselves, unchanged in meaning.
2. **The repair tracks** (`rep1`, `rep2`, … `repN`), one per *rung* of a protection ladder.
3. **The catalog** (`catalog`), when publishing real media: an MSF catalog with the FEC parameters (see "The catalog").
4. **A plain track** (`video`), when publishing real media: the same frames as ordinary LOC on a stream per group, which any player plays without knowing about FEC.

A subscriber chooses its protection by choosing which repair tracks to SUBSCRIBE to, with nothing else: no feedback to the publisher and no per-receiver state in the relay. A viewer on a clean path takes `src` alone; a viewer on a lossy path adds `rep1`, or `rep1` and `rep2`, and so on. Only the viewers who need protection pay for it in bandwidth.

## Blocks and symbols

The source track is cut into **blocks** of consecutive objects (12 by default; with real media, the frames of a GOP or of part of a GOP). Each block is protected on its own.

Within a block, the objects are laid out back to back and cut into fixed-size **symbols** (1100 bytes), and only the last symbol is padded. This gives the one mapping that MoQT doesn't provide: a deterministic map from source objects to symbol indices. A lost source object therefore becomes a known set of erased symbols at the receiver. A symbol that straddles two objects is erased if either object is lost; the alternative, padding every object to whole symbols, avoids that at the cost of padding everywhere.

## The code, and why rungs can be additive

The repair symbols come from a systematic Reed–Solomon code over GF(2^8) with a Cauchy matrix (as in Intel ISA-L): the source symbols are sent as they are, and a block of k source symbols gets up to m repair symbols, with k + m ≤ 256. Any k of the k + m symbols recover the block.

Repair symbol j depends only on j and k, not on how many repair symbols were generated. That is what lets the rungs be **additive**: each rung carries its own disjoint slice of the block's repair symbols (by default each rung adds about 15% of k), and a subscriber on rungs 1 to r holds the union of their slices. Because any symbols will do, it doesn't matter which rungs a symbol came from, only how many arrived. The block is encoded once, and every rung sends its slice of that one encode.

### An alternative code: SWIF (experimental)

`FECMOQ_CODER=swif` swaps the Reed–Solomon code for the random linear code of
[swif-codec](https://github.com/irtf-nwcrg/swif-codec) over the same GF(2^8) (polynomial 0x11d). Blocks, symbols, rungs, repair numbering and the wire header are unchanged; the repair payload's codec byte is 3 instead of 2, and `unpack_repair` refuses a coder mismatch.

- **Coefficients.** Repair symbol j is the sum of the block's source symbols, each times a coefficient taken from a TinyMT32 generator seeded with the 16-bit key j (dense: every coefficient non-zero). The coefficient of source column i depends only on (j, i), so repair symbol j still does not depend on how many were generated, and the rungs stay additive.
- **Not MDS.** With exactly e repair symbols for e erased symbols, the e by e system is singular for a small fraction of the block. Measured on 1000 real blocks (`scripts/check_loopback_matrix.py`): 99.7 % recovered with e repair symbols, all recovered with e + 1 and with e + 2. A receiver that holds more repair symbols than it needs picks an independent subset by elimination; a singular system means "not yet", and the block is retried when another repair symbol arrives.
- **Limits kept.** k + m ≤ 256 as before (the object ids carry a one-byte symbol index), and the repair key is the global repair index j.
- **Cost.** No SIMD, so encoding takes tens of milliseconds for a 131-symbol block where ISA-L takes about one (`docs/bench-swif.md`). The encoder runs after the block's last source object (no incremental mode for SWIF), so it sits on the publisher's critical path.
- **Catalog.** `scheme=rlc-gf256` and `codec=3`; the ISA-L catalog is unchanged.

The shim that wraps swif-codec is in `native/` (see `native/README.md`). SWIF is selectable, ISA-L stays the default, and nothing about the ISA-L path changes.

## Mapping onto MoQT

1. **Source objects ride subgroup streams**, by default one stream per MoQ group. They are reliable: QUIC retransmits them, so they eventually arrive.
2. **Repair symbols ride datagrams**, one repair symbol per datagram and per object. They are never retransmitted: a lost repair datagram is simply gone, and the receiver uses whatever repair did arrive. Every repair object fits in a single datagram, so nothing is fragmented.
3. **Groups and object ids.** A MoQ group is a block (with real media, a GOP, which may hold several blocks). Within a group, an object's id is its symbol index, offset per block when a group holds more than one. On the repair tracks, the object id is the symbol's global repair index, so a receiver knows which repair symbol it holds without parsing the payload. An alternative numbers each rung's objects from 0 and carries the global index in the payload instead, so that every rung's group starts at object 0 for relay caches.

The code also supports other source mappings for comparison, for example the source block itself as symbols on datagrams, or one stream per object, so that a lost packet holds back only its own object. The mapping above is the default.

## What "lost" means

Because source objects are reliable, they always arrive eventually. What matters for live media is whether they arrive in time. In the measurement tools, a source object counts as lost if it hasn't arrived by a **deadline**, measured from when its block started at that receiver (the tools offer a few definitions of that start, e.g. the block's first arrival of any object). Repair turns late or missing source objects into recoverable erasures before the deadline, instead of waiting for retransmission.

## Order on the wire: source first

Repair for a block is only useful after its source, and MoQT priority doesn't cover datagrams. So the publisher itself makes repair rank below source: a block's repair leaves only after that block's source has left the publisher. Without this, repair datagrams for a block can overtake its own source on the wire and delay it.

## Repair format, in the payload

Every repair object carries the sizes of all objects in its block:

    codec:u8 | n_objects:u8 | size[0]:u16 … size[n-1]:u16 | [index:u16] | symbol

A receiver can therefore rebuild the symbol layout from any single repair object, even when the source objects that would have revealed those sizes are exactly the ones that were lost. The `codec` byte names the code that produced the symbol (receivers refuse a mismatch rather than decode garbage), and its high bit marks the form that carries the global repair index. This is deliberately not in MoQT object extension headers: keeping it in the payload uses only the most basic wire features, which is the strongest form of the "no protocol change" claim.

## Repair by FETCH, when FEC isn't enough

If a block still can't be recovered from the repair that arrived, the receiver can FETCH what it is missing (source objects or more repair symbols) from the relay's cache, using ordinary MoQT FETCH. The relay answers from its cache or asks the publisher, which serves FETCH for the source track and every rung over a recent window. Two things follow: the relay must cache the tracks, and how long it keeps them bounds how late a repair can still be fetched.

## The catalog

With real media, the publisher sends an MSF catalog (version `draft-02`) with three kinds of track: the plain track as `packaging: loc`, which an ordinary player selects and plays; the source track as `x-fec-source`, the same frames as FEC source symbols on datagrams; and the repair tracks as `x-fec-repair`. Both FEC packagings are unregistered, so a player without FEC support skips them. The FEC parameters (code, symbol size, objects per block, block duration, blocks per group, object stride, rung count, and the plain track's name) are in the source track's `packagingMetadata` (MSF-02 §5.2.5, `key=value;...`); each repair track's names its source, its rung and its fraction. A FEC-aware player selects the plain track as usual, then subscribes to the source track named for it instead, and to as many repair tracks as it wants. README.md lists the keys.

## MPEG-TS

A transport stream is a source track like any other: objects of whole TS packets (draft-gregoire-moq-msfts-02), a group per random access point, and FEC blocks of consecutive objects within a group. A file is carried byte for byte and paced by its PCR. The subscriber writes the TS back out in order once each block is complete or its window has passed, filling what FEC couldn't recover by FETCH. With the source objects on datagrams, an object is either on time, recovered by FEC, or fetched, and a group's end is signalled by END_OF_GROUP status objects as well as by the repair headers.

## Not covered yet

Choosing bitrate and protection together, content-aware protection (protecting keyframes more than frames nothing depends on), behaviour under congestion with real cross traffic, and multicast.
