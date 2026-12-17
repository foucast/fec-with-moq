// catalogFetch and rangeFetch: a FETCH's range against the objects held, at each threshold of
// draft 18 §10.12 and §10.13; rangeFetch over a media track's blocks (q * 256 + j within a group).
//
//   node --test test/fetch.test.ts

import assert from "node:assert/strict";
import { test } from "node:test";
import { CATALOG_FETCH_GROUPS, catalogFetch, rangeFetch, type CatalogFetch, type RangeFetch } from "../src/fetch.ts";
import type { Location } from "../src/filter.ts";

const at = (group: number, object: number) => ({ group: BigInt(group), object: BigInt(object) });
const N = CATALOG_FETCH_GROUPS;

/** The answer as [items, end]: a group's object as its number, End of Unknown Range as "?g". */
function answer(a: CatalogFetch): [(number | string)[], [number, number]] | string {
  if ("invalid" in a) return "INVALID_RANGE";
  return [a.items.map((it) => (it.unknown ? `?${it.group}` : Number(it.group))),
    [Number(a.endLocation.group), Number(a.endLocation.object)]];
}
const range = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => from + i);

test("catalogFetch: nothing published, or Start after the Largest Object, is INVALID_RANGE", () => {
  assert.equal(answer(catalogFetch(at(0, 0), at(0, 1), undefined, N, false)), "INVALID_RANGE");
  assert.deepEqual(answer(catalogFetch(at(5, 0), at(5, 1), 5n, N, false)), [[5], [5, 1]]);
  assert.equal(answer(catalogFetch(at(5, 1), at(5, 2), 5n, N, false)), "INVALID_RANGE");
  assert.equal(answer(catalogFetch(at(6, 0), at(6, 1), 5n, N, false)), "INVALID_RANGE");
});

test("catalogFetch: End before Start is INVALID_RANGE; End object 0 is the whole group", () => {
  assert.equal(answer(catalogFetch(at(3, 0), at(2, 1), 5n, N, false)), "INVALID_RANGE");
  assert.equal(answer(catalogFetch(at(3, 2), at(3, 1), 5n, N, false)), "INVALID_RANGE");
  assert.deepEqual(answer(catalogFetch(at(3, 2), at(3, 0), 5n, N, false)), [[], [3, 0]]);
  assert.deepEqual(answer(catalogFetch(at(3, 2), at(3, 2), 5n, N, false)), [[], [3, 2]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(3, 0), 5n, N, false)), [[3], [3, 0]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(3, 1), 5n, N, false)), [[3], [3, 1]]);
});

test("catalogFetch: a Start inside a group skips that group's object 0", () => {
  assert.deepEqual(answer(catalogFetch(at(3, 1), at(4, 1), 5n, N, false)), [[4], [4, 1]]);
  assert.deepEqual(answer(catalogFetch(at(3, 1), at(3, 5), 5n, N, false)), [[], [3, 5]]);
});

test("catalogFetch: an End at or past the Largest group ends at {Largest, 1}; before it, as requested", () => {
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(4, 0), 5n, N, false)), [[3, 4], [4, 0]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(4, 7), 5n, N, false)), [[3, 4], [4, 7]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(5, 0), 5n, N, false)), [[3, 4, 5], [5, 1]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(5, 1), 5n, N, false)), [[3, 4, 5], [5, 1]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(5, 9), 5n, N, false)), [[3, 4, 5], [5, 1]]);
  assert.deepEqual(answer(catalogFetch(at(3, 0), at(6, 0), 5n, N, false)), [[3, 4, 5], [5, 1]]);
});

test(`catalogFetch: ${N} groups held, the older ones one End of Unknown Range, at each edge of the window`, () => {
  // Largest N-1: every group from 0 is held
  assert.deepEqual(answer(catalogFetch(at(0, 0), at(N - 1, 1), BigInt(N - 1), N, false)), [range(0, N - 1), [N - 1, 1]]);
  // Largest N: group 0 has left
  assert.deepEqual(answer(catalogFetch(at(0, 0), at(N, 1), BigInt(N), N, false)), [["?0", ...range(1, N)], [N, 1]]);
  assert.deepEqual(answer(catalogFetch(at(1, 0), at(N, 1), BigInt(N), N, false)), [range(1, N), [N, 1]]);
  // Largest 40, oldest held 25: the marker ends at {24, 0}, or at the last group asked for if older
  assert.deepEqual(answer(catalogFetch(at(10, 0), at(40, 1), 40n, N, false)), [["?24", ...range(25, 40)], [40, 1]]);
  assert.deepEqual(answer(catalogFetch(at(10, 0), at(25, 1), 40n, N, false)), [["?24", 25], [25, 1]]);
  assert.deepEqual(answer(catalogFetch(at(10, 0), at(24, 1), 40n, N, false)), [["?24"], [24, 1]]);
  assert.deepEqual(answer(catalogFetch(at(10, 0), at(12, 0), 40n, N, false)), [["?12"], [12, 0]]);
  assert.deepEqual(answer(catalogFetch(at(24, 0), at(40, 1), 40n, N, false)), [["?24", ...range(25, 40)], [40, 1]]);
  assert.deepEqual(answer(catalogFetch(at(24, 1), at(40, 1), 40n, N, false)), [range(25, 40), [40, 1]]);
  assert.deepEqual(answer(catalogFetch(at(25, 0), at(40, 1), 40n, N, false)), [range(25, 40), [40, 1]]);
});

test("catalogFetch: descending, the groups newest first and the marker last, at the first group asked for", () => {
  assert.deepEqual(answer(catalogFetch(at(10, 0), at(40, 1), 40n, N, true)), [[...range(25, 40).reverse(), "?10"], [40, 1]]);
  assert.deepEqual(answer(catalogFetch(at(10, 1), at(40, 1), 40n, N, true)), [[...range(25, 40).reverse(), "?11"], [40, 1]]);
  assert.deepEqual(answer(catalogFetch(at(10, 0), at(24, 1), 40n, N, true)), [["?10"], [24, 1]]);
  assert.deepEqual(answer(catalogFetch(at(25, 0), at(27, 0), 40n, N, true)), [[27, 26, 25], [27, 0]]);
  assert.deepEqual(answer(catalogFetch(at(0, 0), at(N - 1, 1), BigInt(N - 1), N, true)), [range(0, N - 1).reverse(), [N - 1, 1]]);
});

/** A track of `blocks` blocks, `bpg` per group, whose objects in block q of a group are q*256 + j for j in [lo, hi); blocks up to `evicted` have left. */
function media(blocks: number, bpg: number, lo: number, hi: number, evicted = -1) {
  const loc = (b: number, j: number) => at(Math.floor(b / bpg), (b % bpg) * 256 + j);
  const all = Array.from({ length: blocks }, (_, b) => Array.from({ length: hi - lo }, (_, i) => ({ b, ...loc(b, lo + i) }))).flat();
  const groupLast = (g: bigint) => BigInt((Math.min(Number(g) * bpg + bpg - 1, blocks - 1) % bpg) * 256 + hi - 1);
  return (start: Location, end: Location, descending = false) => rangeFetch(all.filter((o) => o.b > evicted),
    evicted >= 0 ? loc(evicted, hi - 1) : undefined, groupLast, all.at(-1), start, end, descending);
}

/** The answer as [items, end]: an object as "g.o", End of Unknown Range as "?g.o". */
function objects(a: RangeFetch): [string[], string] | string {
  if ("invalid" in a) return "INVALID_RANGE";
  return [a.items.map((it) => `${it.unknown ? "?" : ""}${it.group}.${it.object}`), `${a.endLocation.group}.${a.endLocation.object}`];
}
const ids = (g: number, from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => `${g}.${from + i}`);

test("rangeFetch: Start at the Largest Object is one object, one past it INVALID_RANGE; a track with nothing yet INVALID_RANGE", () => {
  const f = media(3, 1, 0, 4);
  assert.deepEqual(objects(f(at(2, 3), at(2, 4))), [["2.3"], "2.4"]);
  assert.equal(objects(f(at(2, 4), at(2, 5))), "INVALID_RANGE");
  assert.equal(objects(f(at(3, 0), at(3, 1))), "INVALID_RANGE");
  // a rung before its first object, while src already has some
  assert.equal(objects(rangeFetch([], undefined, () => 0n, undefined, at(0, 0), at(0, 0), false)), "INVALID_RANGE");
});

test("rangeFetch: End is exclusive, End object 0 the whole group, End before Start INVALID_RANGE", () => {
  const f = media(3, 1, 0, 4);
  assert.deepEqual(objects(f(at(0, 0), at(0, 2))), [["0.0", "0.1"], "0.2"]);
  assert.deepEqual(objects(f(at(0, 2), at(1, 0))), [[...ids(0, 2, 3), ...ids(1, 0, 3)], "1.0"]);
  assert.equal(objects(f(at(1, 0), at(0, 3))), "INVALID_RANGE");
  assert.equal(objects(f(at(1, 2), at(1, 1))), "INVALID_RANGE");
  assert.deepEqual(objects(f(at(1, 2), at(1, 0))), [ids(1, 2, 3), "1.0"]);
});

test("rangeFetch: an End past the Largest Object ends at {Largest.Group, Largest.Object + 1}; inside, as asked", () => {
  const f = media(3, 1, 0, 4);
  assert.deepEqual(objects(f(at(2, 0), at(2, 9))), [ids(2, 0, 3), "2.4"]);
  assert.deepEqual(objects(f(at(2, 0), at(2, 0))), [ids(2, 0, 3), "2.4"]);
  assert.deepEqual(objects(f(at(2, 0), at(9, 0))), [ids(2, 0, 3), "2.4"]);
  assert.deepEqual(objects(f(at(2, 0), at(2, 4))), [ids(2, 0, 3), "2.4"]);
  assert.deepEqual(objects(f(at(2, 0), at(2, 3))), [ids(2, 0, 2), "2.3"]);
  assert.deepEqual(objects(f(at(1, 1), at(1, 0))), [ids(1, 1, 3), "1.0"]);
});

test("rangeFetch: an empty range, a range between two blocks' ids and one outside a rung's objects have no objects", () => {
  assert.deepEqual(objects(media(3, 1, 0, 4)(at(1, 2), at(1, 2))), [[], "1.2"]);
  assert.deepEqual(objects(media(4, 2, 0, 3)(at(0, 3), at(0, 256))), [[], "0.256"]);
  // a rung whose objects are its slice of the global repair indices, 4 and 5
  const rung = media(3, 1, 4, 6);
  assert.deepEqual(objects(rung(at(1, 0), at(1, 4))), [[], "1.4"]);
  assert.deepEqual(objects(rung(at(1, 0), at(1, 0))), [["1.4", "1.5"], "1.0"]);
});

test("rangeFetch: block q of a group at q*256 + j", () => {
  assert.deepEqual(objects(media(4, 2, 0, 3)(at(0, 0), at(2, 0))),
    [[...ids(0, 0, 2), ...ids(0, 256, 258), ...ids(1, 0, 2), ...ids(1, 256, 258)], "1.259"]);
});

test("rangeFetch: past the window, one End of Unknown Range first, at the newest evicted block's last object or the last asked", () => {
  const f = media(6, 1, 0, 4, 2);
  assert.deepEqual(objects(f(at(3, 0), at(4, 0))), [[...ids(3, 0, 3), ...ids(4, 0, 3)], "4.0"]);
  assert.deepEqual(objects(f(at(2, 3), at(3, 0))), [["?2.3", ...ids(3, 0, 3)], "3.0"]);
  assert.deepEqual(objects(f(at(0, 0), at(1, 0))), [["?1.3"], "1.0"]);
  assert.deepEqual(objects(f(at(0, 0), at(2, 0))), [["?2.3"], "2.0"]);
  assert.deepEqual(objects(f(at(0, 0), at(3, 0))), [["?2.3", ...ids(3, 0, 3)], "3.0"]);
  assert.deepEqual(objects(f(at(0, 0), at(2, 2))), [["?2.1"], "2.2"]);
  assert.deepEqual(objects(f(at(0, 2), at(9, 0))), [["?2.3", ...ids(3, 0, 3), ...ids(4, 0, 3), ...ids(5, 0, 3)], "5.4"]);
});

test("rangeFetch: a whole End Group past the window ends the marker at the track's last object in that group", () => {
  assert.deepEqual(objects(media(6, 1, 0, 4, 2)(at(0, 0), at(1, 0))), [["?1.3"], "1.0"]);
  assert.deepEqual(objects(media(6, 1, 4, 6, 2)(at(0, 0), at(1, 0))), [["?1.5"], "1.0"]);
  assert.deepEqual(objects(media(8, 2, 0, 3, 5)(at(0, 0), at(1, 0))), [["?1.258"], "1.0"]);
});

test("rangeFetch: descending, groups newest first and objects ascending, the marker last at Start; it covers the oldest served group's objects below its last", () => {
  const f = media(6, 1, 0, 4, 2);
  assert.deepEqual(objects(f(at(3, 0), at(4, 0))), [[...ids(3, 0, 3), ...ids(4, 0, 3)], "4.0"]);
  assert.deepEqual(objects(f(at(3, 0), at(4, 0), true)), [[...ids(4, 0, 3), ...ids(3, 0, 3)], "4.0"]);
  // one block per group: after 3.3, the marker at Start also spans 3.0 to 3.2, which were served (§11.4.4.2 read in Location order)
  assert.deepEqual(objects(f(at(1, 1), at(9, 0), true)), [[...ids(5, 0, 3), ...ids(4, 0, 3), ...ids(3, 0, 3), "?1.1"], "5.4"]);
});

test("rangeFetch: descending, a Start past its group's last object moves the marker to the next group; at it, it stays", () => {
  const f = media(6, 1, 0, 4, 2);
  assert.deepEqual(objects(f(at(1, 4), at(3, 0), true)), [[...ids(3, 0, 3), "?2.0"], "3.0"]);
  assert.deepEqual(objects(f(at(1, 3), at(3, 0), true)), [[...ids(3, 0, 3), "?1.3"], "3.0"]);
  assert.deepEqual(objects(f(at(2, 4), at(3, 0), true)), [ids(3, 0, 3), "3.0"]);
});

test("rangeFetch: a range with no Location the track can have gets no marker, even with eviction past it", () => {
  // Start 1.4 is past group 1's last object 1.3, End the whole group 1: the first Location the track can have
  // is 2.0, after the last one asked for, 1.3. Block 2 has left, yet neither order reports an unknown range
  const f = media(6, 1, 0, 4, 2);
  assert.deepEqual(objects(f(at(1, 4), at(1, 0))), [[], "1.0"]);
  assert.deepEqual(objects(f(at(1, 4), at(1, 0), true)), [[], "1.0"]);
});

test("rangeFetch: descending, two blocks per group and the window's floor mid-group: the oldest group's held objects, then the marker at Start", () => {
  // blocks 0..5, groups 0..2; block 2 (group 1's first) is the newest evicted, so group 1 keeps 1.256..1.258
  assert.deepEqual(objects(media(6, 2, 0, 3, 2)(at(0, 0), at(9, 0), true)),
    [[...ids(2, 0, 2), ...ids(2, 256, 258), ...ids(1, 256, 258), "?0.0"], "2.259"]);
  assert.deepEqual(objects(media(6, 2, 0, 3, 2)(at(0, 0), at(9, 0))),
    [["?1.2", ...ids(1, 256, 258), ...ids(2, 0, 2), ...ids(2, 256, 258)], "2.259"]);
});
