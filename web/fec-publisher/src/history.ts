// What a media FETCH is answered from: each datagram of `src` and the rungs as it was sent, for the
// last `windowBlocks` blocks whose source is out plus the block being sent, the same span on every
// track (as the Python publisher's ScheduleHistory). Each block's k is kept for the whole run: with
// the rung fractions it gives every track's Locations in any block, so the newest evicted block's
// last Location and a group's last object come from the schedule, not from what is still held.

import { address, repairTrackName, roundHalfEven, rungSlices, type TrackObject } from "fec-decoder/src/schedule.ts";
import { inRange } from "./fetch.ts";
import type { Location } from "./filter.ts";
import { SOURCE_TRACK } from "./producer.ts";

export interface HeldObject extends Location { payload: Uint8Array }

/** What a FETCH is answered from: the objects held in its range, their payload bytes, and the newest evicted Location then. */
export interface Snapshot { objects: HeldObject[]; bytes: number; evictedThrough: Location | undefined }

/** A window of `seconds` in blocks of `gapS` seconds: at least one, rounded half to even as Python's round(). */
export function fetchWindowBlocks(seconds: number, gapS: number): number {
  return Math.max(1, roundHalfEven(seconds / gapS));
}

export class FetchHistory {
  private readonly ks: number[] = [];
  private readonly blocks = new Map<string, HeldObject[][]>();
  /** Each block held: its payload bytes on every track. */
  private readonly blockBytes: number[] = [];
  /** The oldest block held: every block before it has left. */
  private first = 0;
  private readonly windowBlocks: number;
  private readonly rungFracs: number[];
  private readonly blocksPerGroup: number;
  /** Each track's rung: 0 for src, r for repN. */
  private readonly rungOf = new Map<string, number>();

  constructor(windowBlocks: number, rungFracs: number[], blocksPerGroup = 1) {
    this.windowBlocks = windowBlocks;
    this.rungFracs = rungFracs;
    this.blocksPerGroup = blocksPerGroup;
    for (const [r, t] of [SOURCE_TRACK, ...rungFracs.map((_, r) => repairTrackName(r + 1))].entries()) {
      this.blocks.set(t, []);
      this.rungOf.set(t, r);
    }
  }

  /** Block b's source starts, k symbols. */
  begin(b: number, k: number): void {
    this.ks[b] = k;
  }

  /** A datagram as it was sent; one of a block that has already left (a lagging rung) is ignored. */
  add(track: string, b: number, d: TrackObject): void {
    if (b < this.first) return;
    (this.blocks.get(track)![b - this.first] ??= []).push({ group: BigInt(d.group), object: BigInt(d.object), payload: d.payload });
    this.blockBytes[b - this.first] = (this.blockBytes[b - this.first] ?? 0) + d.payload.length;
  }

  /** Block b's source is out: the blocks up to b - windowBlocks leave. */
  sourceOut(b: number): void {
    for (; this.first <= b - this.windowBlocks; this.first++) {
      for (const list of this.blocks.values()) list.shift();
      this.blockBytes.shift();
    }
  }

  /** The payload bytes held on every track, and those of the largest block held. */
  heldBytes(): { window: number; largestBlock: number } {
    const sizes = [...this.blockBytes].map((n) => n ?? 0);
    return { window: sizes.reduce((n, x) => n + x, 0), largestBlock: Math.max(0, ...sizes) };
  }

  /** The track's last Location in the newest block that has left, from the schedule. */
  evictedThrough(track: string): Location | undefined {
    return this.first > 0 ? this.blockLast(track, this.first - 1) : undefined;
  }

  /**
   * The track's last object in group g: in the group's last block, or while that hasn't started in its
   * newest started one; none for a group with no started block.
   */
  groupLast(track: string, g: bigint): bigint | undefined {
    const b = Math.min(Number(g) * this.blocksPerGroup + this.blocksPerGroup - 1, this.ks.length - 1);
    return b >= Number(g) * this.blocksPerGroup ? this.blockLast(track, b).object : undefined;
  }

  /**
   * The objects held in [start, end) (FETCH encoding), ascending, their payload bytes, and evictedThrough
   * at the same moment: kept as they are, whatever leaves later, so the marker never covers an object held.
   */
  snapshot(track: string, start: Location, end: Location): Snapshot {
    const objects = this.blocks.get(track)!.flatMap((list) => list ?? []).filter(inRange(start, end));
    return { objects, bytes: objects.reduce((n, o) => n + o.payload.length, 0), evictedThrough: this.evictedThrough(track) };
  }

  private blockLast(track: string, b: number): Location {
    const k = this.ks[b], rung = this.rungOf.get(track)!;
    const j = rung === 0 ? k - 1 : rungSlices(k, this.rungFracs)[rung - 1].stop - 1;
    const [group, object] = address(b, j, this.blocksPerGroup);
    return { group: BigInt(group), object: BigInt(object) };
  }
}
