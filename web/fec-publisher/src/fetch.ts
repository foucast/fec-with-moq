// A FETCH (draft 18 §10.12) against the objects a track still holds. The newest objects are
// served; requested ones older than them are reported with one End of Unknown Range (§11.4.4.2)
// rather than left as a gap, which would say they never existed (§10.12.3). Every catalog group
// holds one object, object 0, so a catalog range comes down to the groups whose object 0 lies in it.

import type { Location } from "./filter.ts";

/** A catalog FETCH is answered from this many of the newest catalog groups; older ones are an unknown range. */
export const CATALOG_FETCH_GROUPS = 16;

/** One item of the response stream, in the order it is sent: an object held, or End of Unknown Range up to its Location. */
export type FetchItem<T extends Location = Location> = (T & { unknown?: undefined }) | (Location & { unknown: true });

export type RangeFetch<T extends Location = Location> =
  | { invalid: string }
  | { items: FetchItem<T>[]; endLocation: Location };

export type CatalogFetch = RangeFetch;

const before = (a: Location, b: Location) => a.group < b.group || (a.group === b.group && a.object < b.object);
const min = (a: Location, b: Location) => (before(b, a) ? b : a);

/** Whether a Location is in [start, end) in the FETCH encoding (End object 0: the whole group). */
export function inRange(start: Location, end: Location): (l: Location) => boolean {
  return (l) => !before(l, start) && (end.object === 0n ? l.group <= end.group : before(l, end));
}

/**
 * The answer to a FETCH for [start, end) in the FETCH encoding (end: the last Location plus 1,
 * object 0 for the whole group, §10.12.1) over one track's `held` objects, ascending. The track's
 * objects up to `evictedThrough` have left and are reported with one End of Unknown Range;
 * `groupLast(g)` is the track's last object in group g, for a group up to Largest's. `invalid` is a
 * REQUEST_ERROR INVALID_RANGE (§10.12.2, §10.12.3).
 */
export function rangeFetch<T extends Location>(held: readonly T[], evictedThrough: Location | undefined,
  groupLast: (group: bigint) => bigint, largest: Location | undefined, start: Location, end: Location,
  descending: boolean): RangeFetch<T> {
  if (largest === undefined) return { invalid: "nothing published yet" };
  if (before(largest, start)) {
    return { invalid: `start ${start.group}.${start.object} is after the Largest Object ${largest.group}.${largest.object}` };
  }
  const wholeGroup = end.object === 0n;
  if (end.group < start.group || (end.group === start.group && !wholeGroup && end.object < start.object)) {
    return { invalid: `end ${end.group}.${end.object} is before start ${start.group}.${start.object}` };
  }
  const afterLargest = { group: largest.group, object: largest.object + 1n };
  const pastLargest = wholeGroup ? end.group >= largest.group : !before(end, afterLargest);
  const items: FetchItem<T>[] = held.filter(inRange(start, end));
  if (descending) items.sort((a, b) => (a.group === b.group ? Number(a.object - b.object) : a.group > b.group ? -1 : 1));
  // The first and the last Location asked for that the track can have.
  const first = start.object > groupLast(start.group) ? { group: start.group + 1n, object: 0n } : start;
  let last = largest;
  if (!pastLargest) {
    const g = groupLast(end.group);
    last = { group: end.group, object: wholeGroup || end.object > g ? g : end.object - 1n };
  }
  if (evictedThrough && !before(evictedThrough, first) && !before(last, first)) {
    if (descending) items.push({ ...first, unknown: true });
    else items.unshift({ ...min(evictedThrough, last), unknown: true });
  }
  // §10.13: a range past the Largest Object ends at {Largest.Group, Largest.Object + 1}.
  return { items, endLocation: pastLargest ? afterLargest : end };
}

/**
 * The answer to a catalog FETCH, when the track's Largest Object is {largest, 0} and the last `held`
 * groups are served: each group holds object 0 only.
 */
export function catalogFetch(start: Location, end: Location, largest: bigint | undefined, held: number,
  descending: boolean): CatalogFetch {
  if (largest === undefined) return { invalid: "no catalog group published yet" };
  const oldest = largest >= BigInt(held) ? largest - BigInt(held) + 1n : 0n;
  const groups = Array.from({ length: Number(largest - oldest + 1n) }, (_, i) => ({ group: oldest + BigInt(i), object: 0n }));
  return rangeFetch(groups, oldest > 0n ? { group: oldest - 1n, object: 0n } : undefined, () => 0n,
    { group: largest, object: 0n }, start, end, descending);
}
