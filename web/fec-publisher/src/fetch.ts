// A catalog FETCH (draft 18 §10.12) against the catalog groups the publisher answers for. Every
// catalog group holds one object, object 0, so a requested range comes down to the groups whose
// object 0 lies in it. The newest groups are served; requested groups older than them are reported
// with one End of Unknown Range (§11.4.4.2) rather than left as a gap, which would say they never
// existed (§10.12.3).

import type { Location } from "./filter.ts";

/** A catalog FETCH is answered from this many of the newest catalog groups; older ones are an unknown range. */
export const CATALOG_FETCH_GROUPS = 16;

/** One item of the response stream, in the order it is sent: a group's object 0, or End of Unknown Range up to {group, 0}. */
export interface FetchItem { group: bigint; unknown?: true }

export type CatalogFetch =
  | { invalid: string }
  | { items: FetchItem[]; endLocation: Location };

/**
 * The answer to a catalog FETCH for [start, end) in the FETCH encoding (end: the last Location plus
 * 1, object 0 for the whole group, §10.12.1), when the track's Largest Object is {largest, 0} and
 * the last `held` groups are served. `invalid` is a REQUEST_ERROR INVALID_RANGE (§10.12.2, §10.12.3).
 */
export function catalogFetch(start: Location, end: Location, largest: bigint | undefined, held: number,
  descending: boolean): CatalogFetch {
  if (largest === undefined) return { invalid: "no catalog group published yet" };
  if (start.group > largest || (start.group === largest && start.object > 0n)) {
    return { invalid: `start ${start.group}.${start.object} is after the Largest Object ${largest}.0` };
  }
  if (end.group < start.group || (end.group === start.group && end.object !== 0n && end.object < start.object)) {
    return { invalid: `end ${end.group}.${end.object} is before start ${start.group}.${start.object}` };
  }
  const oldest = largest >= BigInt(held) ? largest - BigInt(held) + 1n : 0n;
  const isHeld = (g: bigint) => g >= oldest;
  const first = start.object === 0n ? start.group : start.group + 1n;
  const last = end.group < largest ? end.group : largest;
  const items: FetchItem[] = [];
  for (let g = isHeld(first) ? first : oldest; g <= last; g++) items.push({ group: g });
  if (descending) items.reverse();
  if (!isHeld(first) && first <= last) {
    const lost = isHeld(last) ? oldest - 1n : last;
    if (descending) items.push({ group: first, unknown: true });
    else items.unshift({ group: lost, unknown: true });
  }
  // §10.13: a range past the Largest Object ends at {Largest.Group, Largest.Object + 1}.
  return { items, endLocation: end.group >= largest ? { group: largest, object: 1n } : end };
}
