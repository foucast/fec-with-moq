"""A SUBSCRIBE the relay ends before run_pub's on_subscribe runs (issue #19).

The real run_pub on a real aiomoqt session (MOQTSessionQuic, draft 18): the test is the relay,
feeding the session the transport events its SUBSCRIBE, STOP_SENDING and FETCH arrive as. Only the
QUIC connection under the session, its setup and the PUBLISH_NAMESPACE round trip are stand-ins.
"""
import asyncio
import contextlib
import importlib.util
import inspect
import os
import sys
from types import SimpleNamespace

import pytest

from fecmoq import media
from test_three_track_catalog import FakeMedia

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(scope="module")
def rf():
    sys.path[:0] = [os.path.join(ROOT, "src"), os.path.join(ROOT, "vendor", "aiomoqt")]
    spec = importlib.util.spec_from_file_location("relay_fec", os.path.join(ROOT, "scripts", "relay_fec.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Quic:
    """The QUIC connection under the session: takes every write, hands out stream ids."""
    eventfd = -1
    configuration = SimpleNamespace(is_client=True)

    def __init__(self):
        self.next_id = {False: 0, True: 2}

    def get_next_available_stream_id(self, is_unidirectional=False):
        sid = self.next_id[is_unidirectional]
        self.next_id[is_unidirectional] += 4
        return sid

    def max_datagram_payload(self):
        return 1200

    def send_datagram_frame(self, data):
        return True

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return lambda *a, **k: None


def pub_args(rf, monkeypatch, gate_file, *extra):
    """run_pub's arguments as the command line gives them."""
    got = []

    async def grab(a):
        got.append(a)
    with monkeypatch.context() as m:
        m.setattr(rf, "run_pub", grab)
        m.setattr(sys, "argv", ["relay_fec.py", "pub", "--relay", "moqt://relay.invalid:4433",
                                "--draft", "18", "--ns", "t1", "--media", "fake.mp4",
                                "--gate-file", str(gate_file), *extra])
        rf.main()
    return got[0]


@contextlib.asynccontextmanager
async def running_pub(rf, monkeypatch, args, draft=18):
    """run_pub on a session the test drives as the relay. Yields:
    receive(stream, msg)   the relay sends a message on a stream
    subscribe(stream, rid, name="catalog")
    unsubscribe(stream, rid)
    answers                request id -> the SUBSCRIBE_OK sent, "FETCH_OK", or a FETCH's error code
    state                  run_pub's own dicts, by name"""
    from aiomoqt.client import MOQTClient
    from aiomoqt.messages.subscribe import Subscribe, Unsubscribe
    from aiomoqt.protocol import MOQTSessionQuic
    from aiomoqt.types import FilterType
    from aiopquic.quic.events import StopSendingReceived, StreamDataReceived

    session = MOQTSessionQuic(Quic(), session=MOQTClient("relay.invalid", 4433, use_quic=True,
                                                         supported_drafts=draft))
    handlers, answers, announced = {}, {}, asyncio.Event()

    async def client_session_init():
        pass

    async def publish_namespace(**kw):
        announced.set()
        return SimpleNamespace(request_id=0)

    def record(method, key):
        real = getattr(session, method)

        def call(*a, **kw):
            msg = real(*a, **kw)
            rid = kw["request_msg"].request_id if "request_msg" in kw else kw["request_id"]
            answers[rid] = key(kw, msg)
            return msg
        monkeypatch.setattr(session, method, call, raising=False)

    register = session.register_handler
    monkeypatch.setattr(session, "client_session_init", client_session_init, raising=False)
    monkeypatch.setattr(session, "publish_namespace", publish_namespace, raising=False)
    monkeypatch.setattr(session, "register_handler",
                        lambda t, h: (handlers.__setitem__(t, h), register(t, h)), raising=False)
    record("subscribe_ok", lambda kw, msg: msg)
    record("fetch_ok", lambda kw, msg: "FETCH_OK")
    record("fetch_error", lambda kw, msg: int(kw["error_code"]))

    @contextlib.asynccontextmanager
    async def connect():
        yield session
    monkeypatch.setattr(rf, "client_for", lambda a: SimpleNamespace(connect=connect))

    pub = asyncio.ensure_future(rf.run_pub(args))

    def receive(stream, msg):
        session.quic_event_received(StreamDataReceived(
            stream_id=stream, data=bytes(msg.serialize(prof=session._profile).data),
            end_stream=False))

    def subscribe(stream, rid, name="catalog"):
        receive(stream, Subscribe(request_id=rid, track_namespace=(b"t1",), track_name=name.encode(),
                                  filter_type=FilterType.LATEST_OBJECT, parameters={}))

    def unsubscribe(stream, rid):
        if draft == 16:
            receive(stream, Unsubscribe(request_id=rid))
        else:
            session.quic_event_received(StopSendingReceived(stream_id=stream, error_code=0))
    try:
        await asyncio.wait_for(announced.wait(), 5)
        # run_pub's own dicts, through the closure of its on_subscribe
        state = {}
        todo = list(handlers.values())
        while todo:
            for k, v in inspect.getclosurevars(todo.pop()).nonlocals.items():
                if k not in state:
                    state[k] = v
                    if inspect.isfunction(v):
                        todo.append(v)
        yield SimpleNamespace(session=session, receive=receive, subscribe=subscribe,
                              unsubscribe=unsubscribe, answers=answers, state=state)
    finally:
        pub.cancel()
        await asyncio.gather(pub, return_exceptions=True)


def test_subscribe_ended_before_on_subscribe_runs_leaves_nothing_behind(rf, monkeypatch, tmp_path):
    from aiomoqt.messages.fetch import Fetch
    from aiomoqt.types import FetchType, RequestErrorCode

    monkeypatch.setenv("FECMOQ_CODER", "isal")
    monkeypatch.setattr(media, "Mp4Gops", FakeMedia)
    args = pub_args(rf, monkeypatch, tmp_path / "gate")
    args.cc = None

    async def go():
        async with running_pub(rf, monkeypatch, args) as p:
            state, subscribe = p.state, p.subscribe

            async def joining_fetch(stream, rid, sub):
                p.receive(stream, Fetch(request_id=rid, fetch_type=FetchType.RELATIVE_JOINING,
                                        joining_request_id=sub, joining_start=0, parameters={}))
                await asyncio.sleep(0.05)
                return p.answers.get(rid)

            def entries():
                return (dict(state["current"]), [rid for _, _, rid in state["ending"]],
                        sorted(state["joins"]))
            # subscription 1: served, then ended by the relay
            subscribe(1, 1)
            await asyncio.sleep(0.05)
            assert entries() == ({"catalog": 1}, [1], [1])
            assert state["catalog_history"].group == 0
            p.unsubscribe(1, 1)
            assert entries() == ({}, [], [])
            # subscription 3: SUBSCRIBE and STOP_SENDING in one read, so before its task runs
            subscribe(5, 3)
            p.unsubscribe(5, 3)
            await asyncio.sleep(0.05)
            ended = entries(), state["served"]["catalog"]._sub_for(p.session).generating
            fetch_ended = await joining_fetch(9, 5, sub=3)
            # subscription 7: the track is still there for the next SUBSCRIBE
            subscribe(13, 7)
            await asyncio.sleep(0.05)
            live = entries(), state["served"]["catalog"]._sub_for(p.session).generating
            return ended, fetch_ended, live, await joining_fetch(17, 9, sub=7)

    ended, fetch_ended, live, fetch_live = asyncio.run(go())
    assert (ended, fetch_ended) == ((({}, [], []), False),
                                    int(RequestErrorCode.INVALID_JOINING_REQUEST_ID))
    assert (live, fetch_live) == ((({"catalog": 7}, [7], [7]), True), "FETCH_OK")
