// catalogFetch: a catalog FETCH's range against the groups held, at each threshold of draft 18
// §10.12 and §10.13.
//
//   node --test test/fetch.test.ts

import assert from "node:assert/strict";
import { test } from "node:test";
import { catalogFetch, type CatalogFetch } from "../src/fetch.ts";
import { CATALOG_FETCH_GROUPS } from "../src/publisher.ts";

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
