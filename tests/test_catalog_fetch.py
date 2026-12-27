"""The catalog FETCH answered as the TypeScript publisher answers it (issue #13).

The first part mirrors web/fec-publisher/test/fetch.test.ts case for case -- same inputs, same
items, same End Location or refusal -- against fecmoq.catalog_fetch, so a change on either side
shows up as a mismatch. Each test names the TS test it mirrors.

The second part runs relay_fec.py's CatalogHistory and CatalogFetchServer through aiomoqt's own
FETCH code (PublishedTrack._on_fetch) with a recording session, for the cases of the "catalog
FETCH" tests in web/fec-publisher/test/publisher.test.ts that concern the range.
"""
import asyncio
import importlib.util
import os
import sys
from types import SimpleNamespace

import pytest

from fecmoq.catalog_fetch import CATALOG_FETCH_GROUPS, catalog_fetch

N = CATALOG_FETCH_GROUPS


def at(group, obj):
    return (group, obj)


def answer(a):
    """The answer as (items, end): a group's object as its number, End of Unknown Range as "?g"."""
    if "invalid" in a:
        return "INVALID_RANGE"
    return ([f"?{g}" if unknown else g for g, unknown in a["items"]], list(a["end"]))


def rng(lo, hi):
    return list(range(lo, hi + 1))


def cf(start, end, largest, descending=False):
    return answer(catalog_fetch(start, end, largest, N, descending))


def test_nothing_published_or_start_after_largest_is_invalid_range():
    # mirrors "catalogFetch: nothing published, or Start after the Largest Object, is INVALID_RANGE"
    assert cf(at(0, 0), at(0, 1), None) == "INVALID_RANGE"
    assert cf(at(5, 0), at(5, 1), 5) == ([5], [5, 1])
    assert cf(at(5, 1), at(5, 2), 5) == "INVALID_RANGE"
    assert cf(at(6, 0), at(6, 1), 5) == "INVALID_RANGE"


def test_end_before_start_is_invalid_range_end_object_0_is_whole_group():
    # mirrors "catalogFetch: End before Start is INVALID_RANGE; End object 0 is the whole group"
    assert cf(at(3, 0), at(2, 1), 5) == "INVALID_RANGE"
    assert cf(at(3, 2), at(3, 1), 5) == "INVALID_RANGE"
    assert cf(at(3, 2), at(3, 0), 5) == ([], [3, 0])
    assert cf(at(3, 2), at(3, 2), 5) == ([], [3, 2])
    assert cf(at(3, 0), at(3, 0), 5) == ([3], [3, 0])
    assert cf(at(3, 0), at(3, 1), 5) == ([3], [3, 1])


def test_start_inside_a_group_skips_its_object_0():
    # mirrors "catalogFetch: a Start inside a group skips that group's object 0"
    assert cf(at(3, 1), at(4, 1), 5) == ([4], [4, 1])
    assert cf(at(3, 1), at(3, 5), 5) == ([], [3, 5])


def test_end_at_or_past_largest_group_ends_at_largest_1():
    # mirrors "catalogFetch: an End at or past the Largest group ends at {Largest, 1}; before it, as requested"
    assert cf(at(3, 0), at(4, 0), 5) == ([3, 4], [4, 0])
    assert cf(at(3, 0), at(4, 7), 5) == ([3, 4], [4, 7])
    assert cf(at(3, 0), at(5, 0), 5) == ([3, 4, 5], [5, 1])
    assert cf(at(3, 0), at(5, 1), 5) == ([3, 4, 5], [5, 1])
    assert cf(at(3, 0), at(5, 9), 5) == ([3, 4, 5], [5, 1])
    assert cf(at(3, 0), at(6, 0), 5) == ([3, 4, 5], [5, 1])


def test_window_of_held_groups_older_ones_one_end_of_unknown_range():
    # mirrors "catalogFetch: ${N} groups held, the older ones one End of Unknown Range, at each edge of the window"
    # Largest N-1: every group from 0 is held
    assert cf(at(0, 0), at(N - 1, 1), N - 1) == (rng(0, N - 1), [N - 1, 1])
    # Largest N: group 0 has left
    assert cf(at(0, 0), at(N, 1), N) == (["?0", *rng(1, N)], [N, 1])
    assert cf(at(1, 0), at(N, 1), N) == (rng(1, N), [N, 1])
    # Largest 40, oldest held 25: the marker ends at {24, 0}, or at the last group asked for if older
    assert cf(at(10, 0), at(40, 1), 40) == (["?24", *rng(25, 40)], [40, 1])
    assert cf(at(10, 0), at(25, 1), 40) == (["?24", 25], [25, 1])
    assert cf(at(10, 0), at(24, 1), 40) == (["?24"], [24, 1])
    assert cf(at(10, 0), at(12, 0), 40) == (["?12"], [12, 0])
    assert cf(at(24, 0), at(40, 1), 40) == (["?24", *rng(25, 40)], [40, 1])
    assert cf(at(24, 1), at(40, 1), 40) == (rng(25, 40), [40, 1])
    assert cf(at(25, 0), at(40, 1), 40) == (rng(25, 40), [40, 1])


def test_descending_newest_first_marker_last_at_first_group_asked_for():
    # mirrors "catalogFetch: descending, the groups newest first and the marker last, at the first group asked for"
    assert cf(at(10, 0), at(40, 1), 40, True) == ([*rng(25, 40)[::-1], "?10"], [40, 1])
    assert cf(at(10, 1), at(40, 1), 40, True) == ([*rng(25, 40)[::-1], "?11"], [40, 1])
    assert cf(at(10, 0), at(24, 1), 40, True) == (["?10"], [24, 1])
    assert cf(at(25, 0), at(27, 0), 40, True) == ([27, 26, 25], [27, 0])
    assert cf(at(0, 0), at(N - 1, 1), N - 1, True) == (rng(0, N - 1)[::-1], [N - 1, 1])


# --- through aiomoqt's FETCH code: relay_fec.py's CatalogHistory and CatalogFetchServer ---------

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BLOB = b"\xca\xfe"


@pytest.fixture(scope="module")
def rf():
    sys.path[:0] = [os.path.join(ROOT, "src"), os.path.join(ROOT, "vendor", "aiomoqt")]
    spec = importlib.util.spec_from_file_location("relay_fec", os.path.join(ROOT, "scripts", "relay_fec.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Session:
    """What PublishedTrack._on_fetch uses of a session: records REQUEST_ERROR, FETCH_OK and the
    objects the response stream would carry."""

    def __init__(self):
        self.negotiated_draft = 18
        self._profile = SimpleNamespace(fetch_location_filter=False, fetch_timed_out_range=False, vi64=False)
        self._request_cancel_handlers = {}
        self._requests = {}
        self.error = self.ok = self.objects = None

    def fetch_error(self, request_id, error_code, reason):
        self.error = int(error_code)

    def fetch_ok(self, request_id, end_of_track, largest_group_id, largest_object_id, group_order, **_):
        self.ok = ([largest_group_id, largest_object_id], end_of_track, group_order)

    def register_request_cancel_handler(self, rid, handler):
        pass

    def _bind_fetch(self, rid, track):
        pass

    def _unbind_request(self, rid):
        pass

    async def serve_fetch(self, rid, objects, **_):
        self.objects = objects


def server(rf, groups):
    """A CatalogFetchServer once CatalogPublished has sent groups 0..groups-1."""
    hist = rf.CatalogHistory(BLOB)
    if groups:
        hist.group = groups - 1
    fs = rf.CatalogFetchServer(None, "catalog", hist)
    fs._stream_band = lambda *a, **k: 0
    fs._track_properties = lambda *a, **k: None
    return fs


def run(fs, msg, anchor=None):
    """FETCH msg as relay_fec's on_fetch serves it: (error code) or (End Location, items, EOT)."""
    from aiomoqt.types import FetchType
    s = Session()
    if msg.fetch_type in (FetchType.RELATIVE_JOINING, FetchType.ABSOLUTE_JOINING):
        fs._sub_for(s).joining[msg.joining_request_id] = anchor
    asyncio.run(fs._on_fetch(s, msg))
    if s.error is not None:
        return s.error
    items = [f"?{o.group_id}" if o.end_of_range else o.group_id for o in s.objects]
    assert all(o.payload == BLOB and o.object_id == 0 for o in s.objects if not o.end_of_range)
    assert all(o.object_id == 0 for o in s.objects if o.end_of_range)
    return {"end": s.ok[0], "eot": s.ok[1], "items": items}


def standalone(start, end, order=None):
    from aiomoqt.types import FetchType
    return SimpleNamespace(request_id=7, fetch_type=FetchType.STANDALONE, track_name=b"catalog",
                           start_group=start[0], start_object=start[1], end_group=end[0],
                           end_object=end[1], group_order=order, parameters={})


def joining(sub, joining_start, absolute=False, order=None):
    from aiomoqt.types import FetchType
    return SimpleNamespace(request_id=9, fetch_type=FetchType.ABSOLUTE_JOINING if absolute else FetchType.RELATIVE_JOINING,
                           joining_request_id=sub, joining_start=joining_start, group_order=order,
                           parameters={})


def invalid_range():
    from aiomoqt.types import RequestErrorCode
    return int(RequestErrorCode.INVALID_RANGE)


def test_server_standalone_whole_group_past_largest_after_it_end_before_start(rf):
    # mirrors publisher.test.ts "catalog FETCH: standalone, the whole group, past the Largest
    # Object, after it, and End before Start" (4 groups, Largest 3)
    fs, L = server(rf, 4), 3
    assert run(fs, standalone([L, 0], [L, 0])) == {"end": [L, 1], "eot": 0, "items": [L]}
    assert run(fs, standalone([L - 1, 0], [L + 5, 0])) == {"end": [L, 1], "eot": 0, "items": [L - 1, L]}
    assert run(fs, standalone([0, 0], [L - 1, 0])) == {"end": [L - 1, 0], "eot": 0, "items": [0, 1, 2]}
    assert run(fs, standalone([L, 1], [L, 2])) == invalid_range()
    assert run(fs, standalone([L + 1, 0], [L + 1, 1])) == invalid_range()
    assert run(fs, standalone([2, 0], [1, 1])) == invalid_range()
    # nothing in the range: the header, then FIN
    assert run(fs, standalone([1, 1], [1, 3])) == {"end": [1, 3], "eot": 0, "items": []}
    # fetch.test.ts: End == Start inside a group is an empty range, not a refusal
    assert run(fs, standalone([2, 2], [2, 2])) == {"end": [2, 2], "eot": 0, "items": []}


def test_server_before_any_catalog_group_is_invalid_range(rf):
    # mirrors publisher.test.ts "catalog FETCH: a Joining FETCH before any catalog group is
    # INVALID_RANGE" (the subscription came before group 0: no Joining Location), and fetch.test.ts's
    # standalone case
    fs = server(rf, 0)
    assert run(fs, joining(1, 0), anchor=None) == invalid_range()
    assert run(fs, standalone([0, 0], [0, 1])) == invalid_range()


def test_server_joining_from_the_joining_location(rf):
    # mirrors publisher.test.ts "catalog FETCH: a Joining FETCH is answered from the Joining
    # Location": Largest is group 3, the subscription joined at {2, 0}
    fs = server(rf, 4)
    assert run(fs, joining(1, 0), anchor=(2, 0)) == {"end": [2, 1], "eot": 0, "items": [2]}


def test_server_past_the_held_groups_one_end_of_unknown_range(rf):
    # mirrors publisher.test.ts "catalog FETCH: past the last ${CATALOG_FETCH_GROUPS} groups, one
    # End of Unknown Range; ascending first, descending last"
    from aiomoqt.types import GroupOrder
    n = N + 2
    fs = server(rf, n)
    anchor = (n - 2, 0)                    # the last subscription joined at {n-2, 0}; Largest n-1
    oldest = n - N
    held = rng(oldest, n - 2)
    end = [n - 2, 1]
    assert run(fs, joining(1, 0, absolute=True), anchor) == {"end": end, "eot": 0, "items": [f"?{oldest - 1}", *held]}
    assert run(fs, joining(1, 100), anchor) == {"end": end, "eot": 0, "items": [f"?{oldest - 1}", *held]}
    assert run(fs, joining(1, 0, absolute=True, order=GroupOrder.DESCENDING), anchor) == {
        "end": end, "eot": 0, "items": [*held[::-1], "?0"]}
    # GROUP_ORDER 1 is Ascending, as no parameter is
    assert run(fs, joining(1, 0, absolute=True, order=GroupOrder.ASCENDING), anchor)["items"] == [f"?{oldest - 1}", *held]
    assert run(fs, joining(1, N - 2), anchor)["items"] == held
    assert run(fs, joining(1, N - 1), anchor)["items"] == [f"?{oldest - 1}", *held]


def test_server_absolute_joining_after_the_joining_location_is_invalid_range(rf):
    # mirrors publisher.test.ts "catalog FETCH: an Absolute Joining FETCH starting after the
    # Joining Location is INVALID_RANGE" (4 groups, joined at {2, 0})
    fs = server(rf, 4)
    assert run(fs, joining(1, 2, absolute=True), anchor=(2, 0)) == {"end": [2, 1], "eot": 0, "items": [2]}
    assert run(fs, joining(1, 3, absolute=True), anchor=(2, 0)) == invalid_range()


# --- relay_fec.py's FETCH handler (serve_fetch): what it adds around aiomoqt's FETCH code ------

def standalone_for(track, start, end):
    m = standalone(start, end)
    m.track_name = track.encode()
    return m


def served(rf, fetchers, msg, joins=None, schedule=None):
    """FETCH msg through serve_fetch with these FetchServers: (error code) or (End Location,
    items, EOT), as run()."""
    s = Session()
    stats = {"refused": 0, "failed": 0, "served": 0, "objects": 0, "beyond_window": 0}
    sch = schedule or SimpleNamespace(last_out=0, n_blocks=10)
    asyncio.run(rf.serve_fetch(s, msg, lambda _session, name: fetchers.get(name), joins or {}, sch, stats))
    if s.error is not None:
        return s.error
    items = [f"?{o.group_id}" if o.end_of_range else (o.group_id, o.object_id) for o in s.objects]
    return {"end": s.ok[0], "eot": s.ok[1], "items": items}


@pytest.fixture
def isal_env(monkeypatch):
    monkeypatch.setenv("FECMOQ_CODER", "isal")
    monkeypatch.delenv("FECMOQ_ENCODE", raising=False)


@pytest.mark.parametrize("kind", ["source", "repair"])
def test_serve_fetch_catalog_never_ends_the_track_media_does(rf, isal_env, kind):
    # The catalog is sent for the whole run: once the media schedule has ended, a catalog FETCH
    # reaching the Largest Object still says End of Track 0 (as the TS publisher), while a FETCH
    # for a media or repair track in the same state says 1.
    import fecmoq.moq as fmoq
    sch = fmoq.BlockSchedule(seed=7, n_blocks=3, n_objects=4, gap_s=0.01, rung_fracs=(0.15,))
    sch.last_out = sch.n_blocks - 1                     # every block is out: the media has ended
    spec = (fmoq.FetchSpec(kind="source", source_mapping="datagram") if kind == "source"
            else fmoq.FetchSpec(kind="repair", rung=1))
    media = fmoq.FetchServer(None, "media", fmoq.ScheduleHistory(sch, spec, window_blocks=10))
    media._stream_band = lambda *a, **k: 0
    media._track_properties = lambda *a, **k: None
    fetchers = {"catalog": server(rf, 4), "media": media}
    largest = media._largest
    got = served(rf, fetchers, standalone_for("media", [0, 0], [largest[0] + 5, 0]), schedule=sch)
    assert got["eot"] == 1 and got["end"] == [largest[0], largest[1] + 1]
    got = served(rf, fetchers, standalone_for("catalog", [0, 0], [10, 0]), schedule=sch)
    assert got == {"end": [3, 1], "eot": 0, "items": [(g, 0) for g in range(4)]}
    # a Joining FETCH to the catalog's Largest Object: no End of Track either
    got = served(rf, fetchers, joining(1, 0, absolute=True), joins={1: ("catalog", (3, 0))}, schedule=sch)
    assert got == {"end": [3, 1], "eot": 0, "items": [(g, 0) for g in range(4)]}


def test_serve_fetch_joining_before_catalog_group_0_is_invalid_range(rf):
    # The relay's catalog SUBSCRIBE came before group 0, so it has no Joining Location: run_pub
    # records (name, the Largest Location then) = ("catalog", None). Its Joining FETCH is
    # INVALID_RANGE (as the TS publisher; the subscription brings group 0), also once group 0
    # has gone out since -- not answered from the Largest Location at FETCH time.
    fs = server(rf, 0)
    joins = {1: ("catalog", None)}
    assert served(rf, {"catalog": fs}, joining(1, 0), joins=joins) == invalid_range()
    fs._history.group = 0                                 # group 0 sent after the SUBSCRIBE
    assert served(rf, {"catalog": fs}, joining(1, 0), joins=joins) == invalid_range()
    assert served(rf, {"catalog": fs}, joining(1, 0, absolute=True), joins=joins) == invalid_range()
    # a SUBSCRIBE after group 0 joins at it as before
    assert served(rf, {"catalog": fs}, joining(2, 0), joins={2: ("catalog", (0, 0))}) == {
        "end": [0, 1], "eot": 0, "items": [(0, 0)]}


# --- the catalog subscription's lifecycle (issue #17) ------------------------------------------

class Out:
    """The shared production's output, standing in for aiomoqt's FanoutDelivery: records the
    group of every object written, and the sessions dropped from it."""

    def __init__(self):
        self.groups, self.dropped = [], []

    async def write(self, group, obj, payload, **_):
        self.groups.append(group)

    def drop_session(self, session):
        self.dropped.append(session)


def catalog_track(rf, history, interval=0.001):
    """A CatalogPublished as run_pub's on_subscribe makes it, its production writing to an Out.
    Only aiomoqt's _add_delivery (the per-peer stream delivery) is replaced; generate(), the
    shared production (_ensure_production / _run_production) and _sub_at are aiomoqt's."""
    track = rf.CatalogPublished(None, BLOB, interval, history)
    starts = []
    produce = track.produce

    async def counted(out):
        starts.append(len(track._out.groups))
        await produce(out)
    track.produce = counted

    def add_delivery(sub):
        if track._out is None:
            track._out = Out()
    track._add_delivery = add_delivery
    return track, starts


async def wait_groups(out, n):
    while len(out.groups) < n:
        await asyncio.sleep(0.001)


def test_catalog_production_is_not_restarted_after_its_last_subscription_ends(rf):
    # Issue #17, point 1. run_pub keeps one CatalogPublished per track name (served) and serves
    # every relay SUBSCRIBE with track.generate(); end_subscription stops delivering to an ended
    # one. aiomoqt (0.15.0rc3) starts the shared production once per track and never restarts it:
    # a SUBSCRIBE after the last one ended joins the same produce(), whose group ids go on.
    async def go():
        history = rf.CatalogHistory(BLOB)
        track, starts = catalog_track(rf, history)
        s = Session()
        current, ending, joins = {}, [], {}
        gen1 = asyncio.ensure_future(track.generate(s, 1))
        current["catalog"] = 1
        while track._out is None:
            await asyncio.sleep(0.001)
        await wait_groups(track._out, 3)
        rf.end_subscription(s, track, "catalog", 1, 0.0, current, ending, joins)
        assert track._out.dropped == [s] and not track._sub_for(s).generating
        seen = len(track._out.groups)
        gen2 = asyncio.ensure_future(track.generate(s, 2))     # the relay subscribes again
        current["catalog"] = 2
        await wait_groups(track._out, seen + 3)
        track.end()
        await asyncio.wait([gen1, gen2], timeout=1)
        return track._out.groups, starts, history.group
    groups, starts, last = asyncio.run(go())
    assert starts == [0], "produce() started more than once"
    assert groups == list(range(len(groups))) and last == groups[-1]


def test_restarted_catalog_production_continues_after_the_last_group_sent(rf):
    # Issue #17, point 1, if production ever starts again (a new CatalogPublished for the run's
    # CatalogHistory): its group ids continue after the last group sent, never back to 0, so the
    # subscription and the catalog FETCH (whose window counts from the latest group) stay valid.
    async def go():
        history = rf.CatalogHistory(BLOB)
        written = []
        for _ in range(2):
            out = Out()
            task = asyncio.ensure_future(rf.CatalogPublished(None, BLOB, 0.001, history).produce(out))
            await wait_groups(out, 3)
            task.cancel()
            await asyncio.wait([task])
            written.append(out.groups)
        return written, history.group
    (first, second), last = asyncio.run(go())
    assert first[0] == 0 and second[0] == first[-1] + 1
    assert first + second == list(range(len(first) + len(second))) and last == second[-1]


def test_serve_fetch_joining_an_ended_subscription_is_invalid_joining_request_id(rf, monkeypatch):
    # Issue #17, point 2. Mirrors publisher.test.ts "catalog FETCH: another track is NOT_SUPPORTED,
    # an unknown one DOES_NOT_EXIST, a closed join INVALID_JOINING_REQUEST_ID": once the relay has
    # ended a catalog subscription (end_subscription, run_pub's request-cancel handler), a Joining
    # FETCH naming it is refused INVALID_JOINING_REQUEST_ID, as one naming no subscription is.
    from aiomoqt.protocol import _MOQTSessionMixin
    from aiomoqt.types import RequestErrorCode
    monkeypatch.setattr(Session, "_handle_fetch", _MOQTSessionMixin._handle_fetch, raising=False)
    monkeypatch.setattr(Session, "_msgstr", lambda self, msg: str(msg), raising=False)
    invalid_join = int(RequestErrorCode.INVALID_JOINING_REQUEST_ID)
    fs = server(rf, 4)
    track = SimpleNamespace(_out=Out(), _sub_for=lambda s: SimpleNamespace(generating=True))
    current, ending = {"catalog": 2}, [(track, None, 1), (track, None, 2)]
    joins = {1: ("catalog", (1, 0)), 2: ("catalog", (2, 0))}
    assert served(rf, {"catalog": fs}, joining(99, 0), joins=joins) == invalid_join
    # subscription 1, already replaced by 2, ends: only its own entry goes
    rf.end_subscription(None, track, "catalog", 1, 0.0, current, ending, joins)
    assert served(rf, {"catalog": fs}, joining(1, 0), joins=joins) == invalid_join
    assert served(rf, {"catalog": fs}, joining(1, 0, absolute=True), joins=joins) == invalid_join
    assert served(rf, {"catalog": fs}, joining(2, 0), joins=joins) == {
        "end": [2, 1], "eot": 0, "items": [(2, 0)]}
    # subscription 2, the live one, ends
    rf.end_subscription(None, track, "catalog", 2, 0.0, current, ending, joins)
    assert served(rf, {"catalog": fs}, joining(2, 0), joins=joins) == invalid_join
    assert joins == {} and current == {} and ending == []
