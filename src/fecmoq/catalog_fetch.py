"""A catalog FETCH (draft 18 section 10.12), answered as web/fec-publisher/src/fetch.ts
(catalogFetch) answers it, so a player or relay sees the same answer from either publisher.

Every catalog group holds one object, object 0, so a requested range comes down to the groups whose
object 0 lies in it. The newest CATALOG_FETCH_GROUPS groups are served; requested groups older than
them are reported with one End of Unknown Range (section 11.4.4.2) rather than left as a gap, which
would say they never existed (section 10.12.3).

tests/test_catalog_fetch.py mirrors web/fec-publisher/test/fetch.test.ts case for case: change both
together.
"""

#: A catalog FETCH is answered from this many of the newest catalog groups; older ones are an
#: unknown range. The same number as CATALOG_FETCH_GROUPS in fetch.ts.
CATALOG_FETCH_GROUPS = 16


def catalog_fetch(start, end, largest, held, descending):
    """The answer to a catalog FETCH for [start, end) in the FETCH encoding (end: the last Location
    plus 1, object 0 for the whole group, section 10.12.1), when the track's Largest Object is
    (largest, 0) (None before the first group) and the last `held` groups are served.

    Returns {"invalid": reason} for a REQUEST_ERROR INVALID_RANGE (sections 10.12.2, 10.12.3), or
    {"items": [(group, unknown), ...], "end": (group, object)}: the response stream's items in the
    order they are sent -- a group's object 0, or (unknown True) End of Unknown Range up to
    (group, 0) -- and FETCH_OK's End Location.
    """
    (sg, so), (eg, eo) = start, end
    if largest is None:
        return {"invalid": "no catalog group published yet"}
    if sg > largest or (sg == largest and so > 0):
        return {"invalid": f"start {sg}.{so} is after the Largest Object {largest}.0"}
    if eg < sg or (eg == sg and eo != 0 and eo < so):
        return {"invalid": f"end {eg}.{eo} is before start {sg}.{so}"}
    oldest = largest - held + 1 if largest >= held else 0
    first = sg if so == 0 else sg + 1
    last = min(eg, largest)
    items = [(g, False) for g in range(max(first, oldest), last + 1)]
    if descending:
        items.reverse()
    if first < oldest and first <= last:
        if descending:
            items.append((first, True))
        else:
            items.insert(0, (oldest - 1 if last >= oldest else last, True))
    # section 10.13: a range past the Largest Object ends at {Largest.Group, Largest.Object + 1}
    return {"items": items, "end": (largest, 1) if eg >= largest else (eg, eo)}
