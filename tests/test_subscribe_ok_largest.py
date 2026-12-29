"""The Largest Object in run_pub's SUBSCRIBE_OK (issue #31): what the track has sent so far, so that a
relay without a cache can answer a joining FETCH; nothing for a track that has sent nothing.

The real run_pub on a real aiomoqt session, driven as the relay would (test_on_subscribe_window)."""
import asyncio

import pytest

from fecmoq import media
from test_on_subscribe_window import pub_args, rf, running_pub  # noqa: F401  (rf is a fixture)
from test_three_track_catalog import FakeMedia

DRAFTS = [16, 18]


def on_wire(ok, session):
    """The Largest Object a relay reads from this SUBSCRIBE_OK, or None."""
    from aiomoqt.messages.subscribe import SubscribeOk
    from aiomoqt.utils.buffer import Buffer
    data = bytes(ok.serialize(prof=session._profile).data)
    buf = Buffer(data=data, vi64=session._profile.vi64)
    buf.pull_uint_var(), buf.pull_uint16()               # type, length
    got = SubscribeOk.deserialize(buf, prof=session._profile, buf_end=len(data))
    return (got.largest_group_id, got.largest_object_id) if got.content_exists else None


async def until(cond, timeout=5.0):
    async def poll():
        while not cond():
            await asyncio.sleep(0.005)
    await asyncio.wait_for(poll(), timeout)


@pytest.mark.parametrize("draft", DRAFTS)
def test_catalog(rf, monkeypatch, tmp_path, draft):  # noqa: F811
    monkeypatch.setenv("FECMOQ_CODER", "isal")
    monkeypatch.setattr(media, "Mp4Gops", FakeMedia)
    args = pub_args(rf, monkeypatch, tmp_path / "gate", "--draft", str(draft),
                    "--catalog-interval", "0.05")
    args.cc = None

    async def go():
        async with running_pub(rf, monkeypatch, args, draft) as p:
            p.subscribe(1, 1)
            await until(lambda: 1 in p.answers)
            assert on_wire(p.answers[1], p.session) is None          # nothing sent yet
            await until(lambda: (p.state["catalog_history"].group or 0) >= 2)
            sent = p.state["catalog_history"].group
            p.unsubscribe(1, 1)
            await until(lambda: "catalog" not in p.state["current"])
            p.subscribe(5, 3)
            await until(lambda: 3 in p.answers)
            group, obj = on_wire(p.answers[3], p.session)
            assert obj == 0 and sent <= group <= sent + 1
    asyncio.run(go())


@pytest.mark.parametrize("draft", DRAFTS)
def test_source_and_a_rung_first_subscribed_mid_run(rf, monkeypatch, tmp_path, draft):  # noqa: F811
    """A rung first subscribed mid-run starts at the latest block the source has finished. Its
    SUBSCRIBE_OK must not name that block: a relay may drop what is not after the Largest Object."""
    monkeypatch.setenv("FECMOQ_CODER", "isal")
    monkeypatch.setenv("FECMOQ_REPAIR_AFTER", "queued")
    monkeypatch.setattr(media, "Mp4Gops", FakeMedia)
    gate = tmp_path / "gate"
    args = pub_args(rf, monkeypatch, gate, "--draft", str(draft), "--gap", "0.1", "--blocks", "100",
                    "--source-mapping", "datagram")
    args.cc = None

    async def go():
        async with running_pub(rf, monkeypatch, args, draft) as p:
            served, sch = p.state["served"], p.state["schedule"]
            p.subscribe(1, 1, "src")
            await until(lambda: 1 in p.answers)
            assert on_wire(p.answers[1], p.session) is None
            gate.touch()
            await until(lambda: sch.last_out >= 2)
            # the source again: the last object it sent
            before = served["src"]._largest
            p.unsubscribe(1, 1)
            await until(lambda: "src" not in p.state["current"])
            p.subscribe(5, 3, "src")
            await until(lambda: 3 in p.answers)
            assert before <= on_wire(p.answers[3], p.session) <= served["src"]._largest
            # a rung nobody has subscribed to yet
            latest = sch.last_out
            p.subscribe(9, 5, "rep1")
            await until(lambda: 5 in p.answers)
            assert on_wire(p.answers[5], p.session) is None
            await until(lambda: served["rep1"]._largest is not None)
            assert latest >= 2                                       # it did start mid-run
            # and once it has sent something, that
            before = served["rep1"]._largest
            p.unsubscribe(9, 5)
            await until(lambda: "rep1" not in p.state["current"])
            p.subscribe(13, 7, "rep1")
            await until(lambda: 7 in p.answers)
            assert before <= on_wire(p.answers[7], p.session) <= served["rep1"]._largest
    asyncio.run(go())
