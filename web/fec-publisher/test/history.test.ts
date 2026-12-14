// FetchHistory: the window a media FETCH is answered from, block by block as the publisher sends
// them, and what it gives rangeFetch: the newest evicted block's last Location and a group's last
// object from the schedule.
//
//   node --test test/history.test.ts

import assert from "node:assert/strict";
import { test } from "node:test";
import { rangeFetch } from "../src/fetch.ts";
import type { Location } from "../src/filter.ts";
import { FetchHistory } from "../src/history.ts";
import { blockDatagrams, SOURCE_TRACK } from "../src/producer.ts";

const RUNGS = [0.5, 0.25];
const at = (group: number, object: number) => ({ group: BigInt(group), object: BigInt(object) });
const str = (l: Location) => `${l.group}.${l.object}`;
const ALL = [at(0, 0), at(1 << 20, 0)] as const;

const blockOf = (b: number, bpg: number) =>
  [...blockDatagrams(b, Array.from({ length: 4 }, (_, i) => new Uint8Array(900).fill(4 * b + i)), RUNGS, bpg)];
/** The Locations block b's datagrams have on a track, as sent. */
const sent = (b: number, track: string, bpg = 1) => blockOf(b, bpg).filter((d) => d.track === track).map((d) => str(at(d.group, d.object)));
const lastOf = (b: number, track: string, bpg = 1) => { const d = blockOf(b, bpg).filter((x) => x.track === track).at(-1)!; return at(d.group, d.object); };

/** Block b as the publisher sends it: its source, then (unless held back) its repair. */
function send(h: FetchHistory, b: number, bpg = 1, { repair = true, sourceOut = true } = {}): void {
  const ds = blockOf(b, bpg);
  h.begin(b, ds.filter((d) => d.track === SOURCE_TRACK).length);
  for (const d of ds) if (d.track === SOURCE_TRACK) h.add(d.track, b, d);
  if (sourceOut) h.sourceOut(b);
  if (repair) for (const d of ds) if (d.track !== SOURCE_TRACK) h.add(d.track, b, d);
}
const held = (h: FetchHistory, track: string) => h.snapshot(track, ...ALL).objects.map(str);

/** A FETCH of everything up to the track's Largest, as rangeFetch answers it over the history. */
function fetchAll(h: FetchHistory, track: string, largest: Location, descending = false): string[] {
  const snap = h.snapshot(track, ...ALL);
  const a = rangeFetch(snap.objects, snap.evictedThrough, (g) => h.groupLast(track, g)!, largest, at(0, 0), at(1 << 20, 0), descending);
  if ("invalid" in a) throw new Error(a.invalid);
  return a.items.map((it) => (it.unknown ? `?${str(it)}` : str(it)));
}

test("FetchHistory: the windowBlocks blocks whose source is out, plus the block being sent; the oldest leaves when the next source is out", () => {
  const h = new FetchHistory(2, RUNGS);
  for (const b of [0, 1, 2]) send(h, b);
  assert.deepEqual(held(h, SOURCE_TRACK), [...sent(1, SOURCE_TRACK), ...sent(2, SOURCE_TRACK)]);
  assert.deepEqual(held(h, "rep2"), [...sent(1, "rep2"), ...sent(2, "rep2")]);
  // block 3's source is being sent: block 1 is still held, as in Python's window
  send(h, 3, 1, { sourceOut: false, repair: false });
  assert.deepEqual(held(h, SOURCE_TRACK), [1, 2, 3].flatMap((b) => sent(b, SOURCE_TRACK)));
  assert.deepEqual(h.evictedThrough(SOURCE_TRACK), lastOf(0, SOURCE_TRACK));
  h.sourceOut(3);
  assert.deepEqual(held(h, SOURCE_TRACK), [2, 3].flatMap((b) => sent(b, SOURCE_TRACK)));
  assert.deepEqual(h.evictedThrough(SOURCE_TRACK), lastOf(1, SOURCE_TRACK));
  assert.deepEqual(h.evictedThrough("rep1"), lastOf(1, "rep1"));
  // from the window's floor no marker; from before it, one at the newest evicted block's last object
  const a = rangeFetch(h.snapshot(SOURCE_TRACK, at(2, 0), ALL[1]).objects, h.evictedThrough(SOURCE_TRACK),
    (g) => h.groupLast(SOURCE_TRACK, g)!, lastOf(3, SOURCE_TRACK), at(2, 0), ALL[1], false);
  assert.ok(!("invalid" in a) && a.items.every((it) => !it.unknown));
  assert.deepEqual(fetchAll(h, SOURCE_TRACK, lastOf(3, SOURCE_TRACK)),
    [`?${str(lastOf(1, SOURCE_TRACK))}`, ...[2, 3].flatMap((b) => sent(b, SOURCE_TRACK))]);
});

test("FetchHistory: a snapshot keeps its objects and evictedThrough while blocks leave, and holds the range asked only", () => {
  const h = new FetchHistory(2, RUNGS);
  for (const b of [0, 1, 2]) send(h, b);
  const snap = h.snapshot(SOURCE_TRACK, ...ALL);
  const before = [...snap.objects];
  assert.deepEqual(snap.evictedThrough, lastOf(0, SOURCE_TRACK));
  for (const b of [3, 4]) send(h, b);
  assert.deepEqual(snap.objects, before);
  assert.deepEqual(snap.evictedThrough, lastOf(0, SOURCE_TRACK));
  assert.deepEqual(h.evictedThrough(SOURCE_TRACK), lastOf(2, SOURCE_TRACK));
  assert.equal(snap.objects.length, 2 * sent(0, SOURCE_TRACK).length);
  assert.equal(snap.bytes, snap.objects.reduce((n, o) => n + o.payload.length, 0));
  const part = h.snapshot(SOURCE_TRACK, at(4, 1), at(4, 3));
  assert.deepEqual(part.objects.map(str), ["4.1", "4.2"]);
  assert.equal(part.bytes, part.objects[0].payload.length + part.objects[1].payload.length);
});

test("FetchHistory: a rung's repair added after its block has left is ignored; the marker covers that block from the schedule, with no gap", () => {
  const h = new FetchHistory(1, RUNGS);
  send(h, 0, 1, { repair: false });
  send(h, 1);
  for (const d of blockOf(0, 1)) if (d.track === "rep1") h.add(d.track, 0, d);
  assert.deepEqual(held(h, "rep1"), sent(1, "rep1"));
  // nothing of block 0 was ever held on rep1, yet its scheduled last Location bounds the marker
  assert.deepEqual(h.evictedThrough("rep1"), lastOf(0, "rep1"));
  assert.deepEqual(fetchAll(h, "rep1", lastOf(1, "rep1")), [`?${str(lastOf(0, "rep1"))}`, ...sent(1, "rep1")]);
  send(h, 2);
  assert.deepEqual(h.evictedThrough("rep1"), lastOf(1, "rep1"));
});

test("FetchHistory: a window of one block: the block whose source is out and the one being sent, the marker at the block before them", () => {
  const h = new FetchHistory(1, RUNGS);
  for (const b of [0, 1]) send(h, b);
  send(h, 2, 1, { sourceOut: false, repair: false });
  assert.deepEqual(fetchAll(h, SOURCE_TRACK, lastOf(2, SOURCE_TRACK)),
    [`?${str(lastOf(0, SOURCE_TRACK))}`, ...sent(1, SOURCE_TRACK), ...sent(2, SOURCE_TRACK)]);
  assert.deepEqual(fetchAll(h, SOURCE_TRACK, lastOf(2, SOURCE_TRACK), true),
    [...sent(2, SOURCE_TRACK), ...sent(1, SOURCE_TRACK), "?0.0"]);
});

test("FetchHistory: groupLast of a group that has left is the track's last object in its last block; a whole End Group's marker ends there", () => {
  const h = new FetchHistory(1, RUNGS, 2);
  for (const b of [0, 1, 2, 3]) send(h, b, 2);
  assert.equal(h.groupLast(SOURCE_TRACK, 0n), lastOf(1, SOURCE_TRACK, 2).object);
  assert.equal(h.groupLast("rep2", 0n), lastOf(1, "rep2", 2).object);
  assert.equal(h.groupLast("rep1", 1n), lastOf(3, "rep1", 2).object);
  const a = rangeFetch(h.snapshot(SOURCE_TRACK, at(0, 0), at(0, 0)).objects, h.evictedThrough(SOURCE_TRACK),
    (g) => h.groupLast(SOURCE_TRACK, g)!, lastOf(3, SOURCE_TRACK, 2), at(0, 0), at(0, 0), false);
  assert.ok(!("invalid" in a));
  assert.deepEqual(a.items.map((it) => `${it.unknown ? "?" : ""}${str(it)}`), [`?${str(lastOf(1, SOURCE_TRACK, 2))}`]);
});

test("FetchHistory: groupLast while the group's last block hasn't started is its newest started block's; none for a group with no block started", () => {
  const h = new FetchHistory(4, RUNGS, 2);
  send(h, 0, 2);
  assert.equal(h.groupLast(SOURCE_TRACK, 0n), lastOf(0, SOURCE_TRACK, 2).object);
  assert.equal(h.groupLast("rep2", 0n), lastOf(0, "rep2", 2).object);
  assert.equal(h.groupLast(SOURCE_TRACK, 1n), undefined);
  h.begin(1, sent(1, SOURCE_TRACK, 2).length);
  assert.equal(h.groupLast(SOURCE_TRACK, 0n), lastOf(1, SOURCE_TRACK, 2).object);
});
