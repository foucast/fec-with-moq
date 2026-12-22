// The receiving end of the FEC tracks, for checks: source and repair datagrams gathered per block
// (the inverse of the schedule's address), then each block rebuilt with web/fec-decoder, with the code
// its datagrams' codec names. Given the catalog's codec, a datagram of another codec is dropped and
// counted apart; without it, a block whose datagrams carry more than one codec is not decoded.

import { xFecCodec } from "fec-decoder/src/catalog.ts";
import { coderFor, hasCoder } from "fec-decoder/src/coder.ts";
import { fromSymbols, layoutBlock } from "fec-decoder/src/layout.ts";
import { OBJECT_STRIDE } from "fec-decoder/src/schedule.ts";
import { parseRepairObject } from "fec-decoder/src/wire.ts";
import { SOURCE_TRACK } from "./producer.ts";

interface Pending { sizes: number[]; codecs: Set<number>; source: Map<number, Uint8Array>; repair: Map<number, Uint8Array> }

export type BlockOutcome =
  | { block: number; status: "intact" | "recovered"; k: number; source: number; repair: number; objects: Uint8Array[] }
  | { block: number; status: "lost"; k: number; source: number; repair: number; reason: string };

export class BlockCollector {
  private readonly blocks = new Map<number, Pending>();
  private readonly bpg: number;
  private readonly codec: number | undefined;
  /** Datagrams that don't parse as the repair-object format. */
  malformed = 0;
  /** Datagrams of a codec other than the catalog's, dropped. */
  codecMismatch = 0;

  /** codec: the wire codec id the catalog names; datagrams of another codec are dropped and counted apart. */
  constructor(blocksPerGroup = 1, codec?: number) {
    this.bpg = blocksPerGroup;
    this.codec = codec;
  }

  /** Gather one datagram; "codec" when it was dropped for a codec other than the catalog's. */
  add(track: string, group: number, object: number, payload: Uint8Array): "ok" | "malformed" | "codec" {
    let r;
    try { r = parseRepairObject(payload); } catch { this.malformed++; return "malformed"; }
    if (this.codec !== undefined && r.codec !== this.codec) { this.codecMismatch++; return "codec"; }
    const j = this.bpg === 1 ? object : object % OBJECT_STRIDE;
    const b = this.bpg === 1 ? group : group * this.bpg + Math.floor(object / OBJECT_STRIDE);
    let p = this.blocks.get(b);
    if (!p) this.blocks.set(b, p = { sizes: r.sizes, codecs: new Set(), source: new Map(), repair: new Map() });
    p.codecs.add(r.codec);
    // a repair object in the INDEXED form carries its global repair index; its object id may then be
    // its position in the rung
    if (track === SOURCE_TRACK) p.source.set(j, r.symbol); else p.repair.set(r.index ?? j, r.symbol);
    return "ok";
  }

  /** Why the run fails for datagrams of another codec than the catalog's, or undefined. */
  codecFailure(): string | undefined {
    if (this.codecMismatch) return `${this.codecMismatch} datagram(s) of a codec other than the catalog's ${this.codec}`;
  }

  blockIds(): number[] {
    return [...this.blocks.keys()].sort((x, y) => x - y);
  }

  /** Block b's object sizes, from any of its datagrams; undefined if none arrived. */
  sizes(b: number): number[] | undefined {
    return this.blocks.get(b)?.sizes;
  }

  decode(b: number): BlockOutcome {
    const p = this.blocks.get(b);
    if (!p) throw new RangeError(`no datagram of block ${b}`);
    const lay = layoutBlock(p.sizes);
    const base = { block: b, k: lay.k, source: p.source.size, repair: p.repair.size };
    const [codec, ...more] = p.codecs;
    if (more.length) return { ...base, status: "lost", reason: `datagrams of codecs ${[...p.codecs].join(", ")} in one block` };
    if (!hasCoder(codec)) return { ...base, status: "lost", reason: `codec ${codec} has no decoder here` };
    let r;
    try {
      r = coderFor(codec).recover(lay.k, p.source, p.repair);
    } catch (e) {
      // symbols of inconsistent lengths from the network: lost, as a block that doesn't decode
      return { ...base, status: "lost", reason: (e as Error).message };
    }
    if (!r.ok) return { ...base, status: "lost", reason: r.reason };
    return { ...base, status: p.source.size >= lay.k ? "intact" : "recovered", objects: fromSymbols(lay, r.value) };
  }
}

/**
 * The collector for a catalog's FEC source track: it decodes with the code x-fec names, and drops a
 * datagram of another codec and counts it apart (codecMismatch). Refused when x-fec names no code
 * decoded here.
 */
export function catalogCollector(xfec: { scheme?: unknown; codec?: unknown }, blocksPerGroup: number):
    { collector: BlockCollector; codec: number } | { refused: string } {
  const codec = xFecCodec(xfec);
  if (codec === undefined) return { refused: `scheme ${xfec.scheme} codec ${xfec.codec} is not a code decoded here` };
  return { collector: new BlockCollector(blocksPerGroup, codec), codec };
}

export interface Arrival { track: string; block: number; at: number }

export interface Received { track: string; group: number; object: number; payload: Uint8Array; at: number }

/**
 * Every datagram into the collector, and what arrived per track and per block. A datagram dropped for
 * its codec is left out of what arrived; one that doesn't parse is still counted, as before.
 */
export function gather(collector: BlockCollector, datagrams: Iterable<Received>, blocksPerGroup: number):
    { counts: Record<string, number>; got: Map<number, Record<string, number>>; arrivals: Arrival[] } {
  const counts: Record<string, number> = {};
  const got = new Map<number, Record<string, number>>();
  const arrivals: Arrival[] = [];
  for (const { track, group, object, payload, at } of datagrams) {
    if (collector.add(track, group, object, payload) === "codec") continue;
    counts[track] = (counts[track] ?? 0) + 1;
    const b = blocksPerGroup === 1 ? group : group * blocksPerGroup + Math.floor(object / OBJECT_STRIDE);
    arrivals.push({ track, block: b, at });
    const g = got.get(b) ?? {};
    g[track] = (g[track] ?? 0) + 1;
    got.set(b, g);
  }
  return { counts, got, arrivals };
}

/**
 * The blocks a late subscriber can judge: from the first block where every one of `tracks` has
 * delivered a datagram (a relay may start one track's subscription groups after another's), and
 * after every block that had a datagram before `ready` (the last SUBSCRIBE_OK, so possibly partial),
 * up to but not including the last block seen (cut by the stop). Empty if a track delivered nothing.
 */
export function countedBlocks(arrivals: Arrival[], tracks: string[], ready: number): number[] {
  const firstOf = new Map<string, number>();
  let beforeReady = -1, firstAfter = Infinity, last = -1;
  for (const { track, block, at } of arrivals) {
    firstOf.set(track, Math.min(firstOf.get(track) ?? Infinity, block));
    if (at < ready) beforeReady = Math.max(beforeReady, block); else firstAfter = Math.min(firstAfter, block);
    last = Math.max(last, block);
  }
  if (tracks.some((t) => !firstOf.has(t))) return [];
  const joined = Math.max(...tracks.map((t) => firstOf.get(t)!));
  const first = Math.max(joined, 1 + (beforeReady >= 0 ? beforeReady : firstAfter));
  return Array.from({ length: Math.max(0, last - first) }, (_, i) => first + i);
}

/**
 * The least last counted block of a subscriber that listened `secs` seconds after `ready`: from the
 * first block that arrived after `ready`, one block per `blockS` seconds, less `slack` of them and
 * three blocks (the one cut by the stop, and two for the timers). Undefined if nothing arrived after
 * `ready`. A last counted block short of it means the tracks stopped arriving before the end.
 */
export function leastLastBlock(arrivals: Arrival[], ready: number, secs: number, blockS: number, slack = 0.05): number | undefined {
  let first = Infinity;
  for (const { block, at } of arrivals) if (at >= ready) first = Math.min(first, block);
  return first === Infinity ? undefined : first + Math.floor(secs / blockS * (1 - slack)) - 3;
}
