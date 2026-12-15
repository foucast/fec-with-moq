// What subscribe-check --fetch checks in a FETCH answer: the objects the subscription received in the
// range that the answer neither carried nor covered with an End of Unknown Range; and which blocks a
// stretch of time holds, so a run's metrics can be taken over the FETCH interval alone.

/** A Location as [group, object]. */
export type Loc = readonly [group: number, object: number];

/** One item of a FETCH response as it arrived: an object, or End of Unknown Range at its Location. */
export interface SeenItem { at: Loc; unknown: boolean }

const before = (a: Loc, b: Loc) => a[0] < b[0] || (a[0] === b[0] && a[1] < b[1]);

/**
 * Whether an End of Unknown Range of the response covers l. Read in Location order (§11.4.4.2; M2 of
 * the GH#22 plan), a marker covers what lies between the last object serialized before it and its own
 * Location: ascending, after that object up to the marker; descending, from the marker up to before
 * that object, which with the marker last is the oldest served group's last object. With no object
 * before it, a marker reaches the edge of the range.
 */
export function coveredByUnknown(items: readonly SeenItem[], descending: boolean): (l: Loc) => boolean {
  const spans: { marker: Loc; prior?: Loc }[] = [];
  let prior: Loc | undefined;
  for (const it of items) {
    if (it.unknown) spans.push({ marker: it.at, prior });
    else prior = it.at;
  }
  return (l) => spans.some(({ marker, prior }) => (descending
    ? !before(l, marker) && (!prior || before(l, prior))
    : !before(marker, l) && (!prior || before(prior, l))));
}

/**
 * The Locations the subscription received in groups [from, to], before `end` (FETCH_OK's End Location,
 * object 0 for the whole group), that the answer neither carried nor covered with an unknown range.
 */
export function missedByFetch(received: readonly Loc[], items: readonly SeenItem[], descending: boolean,
  from: number, to: number, end?: Loc): Loc[] {
  const fetched = new Set(items.filter((it) => !it.unknown).map((it) => `${it.at[0]}.${it.at[1]}`));
  const covered = coveredByUnknown(items, descending);
  return received.filter((l) => l[0] >= from && l[0] <= to && (!end || (end[1] === 0 ? l[0] <= end[0] : before(l, end)))
    && !fetched.has(`${l[0]}.${l[1]}`) && !covered(l));
}

/**
 * The first and last block whose slot falls in [fromMs, toMs], block b's slot being
 * ref.slotMs + (b - ref.block) × blockMs from any block whose slot is known; first > last when none does.
 */
export function blocksInInterval(ref: { block: number; slotMs: number }, blockMs: number, fromMs: number,
  toMs: number): [number, number] {
  return [ref.block + Math.ceil((fromMs - ref.slotMs) / blockMs), ref.block + Math.floor((toMs - ref.slotMs) / blockMs)];
}
