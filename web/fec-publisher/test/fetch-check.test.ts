// subscribe-check --fetch's verdict on an answer: what the subscription got in the range that the
// answer neither carried nor covered with End of Unknown Range, in both group orders (read in
// Location order, §11.4.4.2); and the blocks a FETCH interval holds.
//
//   node --test test/fetch-check.test.ts

import assert from "node:assert/strict";
import { test } from "node:test";
import { blocksInInterval, missedByFetch, type Loc, type SeenItem } from "../src/fetch-check.ts";

/** Two blocks per group, ten src objects a block: group g holds g.0..g.9 and g.256..g.265. */
const group = (g: number): Loc[] => [0, 256].flatMap((q) => Array.from({ length: 10 }, (_, j): Loc => [g, q + j]));
const received = [0, 1, 2, 3].flatMap(group);
const obj = (l: Loc): SeenItem => ({ at: l, unknown: false });
const marker = (g: number, o: number): SeenItem => ({ at: [g, o], unknown: true });
const str = (ls: Loc[]) => ls.map((l) => l.join("."));
const without = (ls: Loc[], ...gone: string[]) => ls.filter((l) => !gone.includes(l.join(".")));

test("missedByFetch ascending: the marker first covers the range up to it; a held object left out is missed", () => {
  // groups 1-2, block 2 (1.0..1.9) has left: the marker at its last object, then what is held
  const held = [...group(1).slice(10), ...group(2)];
  assert.deepEqual(missedByFetch(received, [marker(1, 9), ...held.map(obj)], false, 1, 2), []);
  assert.deepEqual(str(missedByFetch(received, [marker(1, 9), ...without(held, "2.3").map(obj)], false, 1, 2)), ["2.3"]);
  // a marker short of the evicted block leaves its tail uncovered
  assert.deepEqual(str(missedByFetch(received, [marker(1, 5), ...held.map(obj)], false, 1, 2)), ["1.6", "1.7", "1.8", "1.9"]);
  // only the groups asked for count, and nothing from FETCH_OK's End Location on
  assert.deepEqual(str(missedByFetch(received, [marker(1, 9), ...held.slice(0, 13).map(obj)], false, 1, 2, [2, 3])), []);
  assert.deepEqual(str(missedByFetch(received, [marker(1, 9), ...held.slice(0, 13).map(obj)], false, 1, 2, [2, 0])),
    str(held.slice(13)));
});

test("missedByFetch descending: the marker last covers from it up to the oldest served group's last object", () => {
  // groups newest first, objects ascending within a group, the marker last at Start
  const items = [...group(2), ...group(1).slice(10)].map(obj);
  assert.deepEqual(missedByFetch(received, [...items, marker(1, 0)], true, 1, 2), []);
  // in Location order the marker also claims the oldest served group's objects below its last: 1.258 is not missed
  assert.deepEqual(missedByFetch(received, [...without([...group(2), ...group(1).slice(10)], "1.258").map(obj), marker(1, 0)],
    true, 1, 2), []);
  // but not that last object itself, nor anything of a newer group
  const noLast = without([...group(2), ...group(1).slice(10)], "1.265", "2.3");
  assert.deepEqual(str(missedByFetch(received, [...noLast.map(obj), marker(1, 0)], true, 1, 2)), ["1.265", "2.3"]);
  // a marker past Start leaves what lies before it uncovered
  assert.deepEqual(str(missedByFetch(received, [...items, marker(1, 5)], true, 1, 2)), ["1.0", "1.1", "1.2", "1.3", "1.4"]);
  // nothing served: the marker covers everything from it
  assert.deepEqual(missedByFetch(received, [marker(1, 0)], true, 1, 2), []);
});

test("blocksInInterval: the blocks whose slot lies in the interval, from one known slot", () => {
  const ref = { block: 10, slotMs: 1000 };
  assert.deepEqual(blocksInInterval(ref, 200, 1000, 1400), [10, 12]);
  assert.deepEqual(blocksInInterval(ref, 200, 1001, 1399), [11, 11]);
  assert.deepEqual(blocksInInterval(ref, 200, 500, 700), [8, 8]);
  const [first, last] = blocksInInterval(ref, 200, 1050, 1100);
  assert.ok(first > last);
});
