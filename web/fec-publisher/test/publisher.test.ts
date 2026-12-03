// The publisher against a stand-in MoqtConnection: SUBSCRIBE filters and the Largest Object in
// SUBSCRIBE_OK, and the catalog's FETCH, without a relay.
//
//   node --test test/publisher.test.ts

import assert from "node:assert/strict";
import { after, test } from "node:test";
import { decodeFetchHeader18, decodeFetchObject18, encodeFetchEndOfRange18, encodeFetchHeader18, encodeFetchObject18,
  MessageParam, RequestError18, resolveJoiningFetchRange, vi64EncodingLength, writeVi64, type Fetch, type FetchAcceptOptions,
  type FetchObjectFields, type FetchObjectPrior18, type GroupOrder, type SubscriptionFilter } from "@openmoq/transport";
import type { MoqtConnection } from "@openmoq/webtransport";
import { MediaBlocks } from "../src/media.ts";
import { blockDatagrams } from "../src/producer.ts";
import { CATALOG_FETCH_GROUPS, FecPublisher } from "../src/publisher.ts";
import { filterWindow, requestedFilter, subscribeOkParams, type Location } from "../src/filter.ts";

/** A draft-18 SUBSCRIPTION_FILTER value (§5.1.2): Filter Type, then for AbsoluteStart its Start Location, as vi64. */
function filterBytes(f: SubscriptionFilter): Uint8Array {
  const type = { NextGroupStart: 1n, LargestObject: 2n, LatestObject: 2n, AbsoluteStart: 3n }[f.type as string]!;
  const fields = f.type === "AbsoluteStart" ? [type, f.startGroup, f.startObject] : [type];
  const out = new Uint8Array(fields.reduce((n, v) => n + vi64EncodingLength(v), 0));
  fields.reduce((at, v) => { writeVi64(v, out, at); return at + vi64EncodingLength(v); }, 0);
  return out;
}
const params = (f?: SubscriptionFilter) =>
  new Map<bigint, unknown[]>(f ? [[MessageParam.SUBSCRIPTION_FILTER, [filterBytes(f)]]] : []);

type Sent = { alias: bigint; group: bigint; object: bigint };

/** An incoming FETCH and what the publisher answered: REQUEST_ERROR, or FETCH_OK and the response stream's bytes. */
interface FetchRec {
  q: Fetch["fetch"]; order: GroupOrder; error?: { code: bigint; reason: string }; ok?: FetchAcceptOptions;
  bytes: number[]; prior?: FetchObjectPrior18; first: boolean; end?: "fin" | "abort";
}

/** Records what the publisher writes; `onDatagram` runs before each datagram is recorded. */
class FakeConn {
  onSubscribe?: (id: bigint, ns: Uint8Array[], name: Uint8Array, p: Map<bigint, unknown>) => void;
  onSubscribeClosed?: (id: bigint) => void;
  /** Runs while a subgroup stream is being opened, before it is returned. */
  onOpen: () => Promise<void> | void = () => {};
  /** Return a promise that never settles to hang an object's write. */
  objectWrite: () => Promise<void> | void = () => {};
  accepted = new Map<bigint, { alias: bigint; largest?: Location }>();
  datagrams: Sent[] = [];
  subgroups: Sent[] = [];
  onDatagram: (d: Sent) => void = () => {};
  /** How long a datagram's write takes, in ms (a slow send path). */
  delay: (d: Sent) => number = () => 0;
  /** When each datagram's write began, in the order of `datagrams`. */
  times: number[] = [];
  onObject: (d: Sent) => void = () => {};
  onFetch?: (id: bigint, f: Fetch) => void;
  fetches = new Map<bigint, FetchRec>();
  /** The Largest Location each SUBSCRIBE_OK carried: the subscription's Joining Location (draft 18 §5.1). */
  joiningLocations = new Map<bigint, Location>();
  /** Runs inside acceptSubscribe once SUBSCRIBE_OK is out: where the session releases a Joining FETCH held back while Pending. */
  onAccept: (id: bigint) => void = () => {};
  /** Runs before each write to a FETCH response stream; throw to fail it. */
  fetchWrite: (r: FetchRec) => void = () => {};
  /** The peer has ended the FETCH: abortIncomingFetch finds it already terminal. */
  peerCancelled = false;
  private nextId = 0n;

  subscribe(name: string, f?: SubscriptionFilter): bigint {
    const id = this.nextId++;
    this.onSubscribe!(id, [], new TextEncoder().encode(name), params(f));
    return id;
  }
  async publishNamespace() { return 0n; }
  async acceptSubscribe(id: bigint, alias: bigint, o?: { parameters?: Map<bigint, unknown[]> }) {
    const largest = o?.parameters?.get(MessageParam.LARGEST_OBJECT)?.[0] as Location | undefined;
    this.accepted.set(id, { alias, largest });
    if (largest) this.joiningLocations.set(id, largest);
    this.onAccept(id);
  }
  async rejectSubscribe() {}
  /** A write in progress: as the session's datagram writer, a second one at once fails. */
  private writing = false;
  async sendDatagram(alias: bigint, group: bigint, object: bigint) {
    if (this.writing) throw new Error("Invalid state: WritableStream is locked");
    const d = { alias, group, object };
    const at = performance.now();
    const ms = this.delay(d);
    this.writing = true;
    try { if (ms) await new Promise((r) => setTimeout(r, ms)); } finally { this.writing = false; }
    this.onDatagram(d);
    this.datagrams.push(d);
    this.times.push(at);
  }
  streams: { alias: bigint; group: bigint; firstObject?: boolean; objects: bigint[]; props: Uint8Array[]; end?: string }[] = [];
  async openSubgroup(alias: bigint, group: bigint, _sub: bigint, o: { firstObject?: boolean }) {
    await this.onOpen();
    this.streams.push({ alias, group, firstObject: o.firstObject, objects: [], props: [] });
    return { alias, group, i: this.streams.length - 1 };
  }
  async sendObject(s: { alias: bigint; group: bigint; i: number }, object: bigint, _p: Uint8Array, props?: Uint8Array) {
    await this.objectWrite();
    this.onObject({ alias: s.alias, group: s.group, object });
    this.subgroups.push({ alias: s.alias, group: s.group, object });
    this.streams[s.i].objects.push(object);
    if (props) this.streams[s.i].props.push(props);
  }
  async closeSubgroup(s: { i: number }) { this.streams[s.i].end = "fin"; }
  async resetSubgroup(s: { i: number }) { this.streams[s.i].end = "reset"; }
  async publishDone() {}

  fetch(q: Fetch["fetch"], groupOrder?: bigint): bigint {
    const id = this.nextId++;
    this.fetches.set(id, { q, order: groupOrder === 2n ? "descending" : "ascending", bytes: [], first: true });
    const parameters = new Map<bigint, unknown[]>(groupOrder === undefined ? [] : [[MessageParam.GROUP_ORDER, [groupOrder]]]);
    this.onFetch!(id, { type: "FETCH", requestId: id, fetch: q, parameters } as Fetch);
    return id;
  }
  standalone(name: string, start: [number, number], end: [number, number], o: { ns?: string; order?: bigint } = {}): bigint {
    return this.fetch({ fetchType: 0x1, trackNamespace: [new TextEncoder().encode(o.ns ?? "ns")], trackName: new TextEncoder().encode(name),
      startLocation: { group: BigInt(start[0]), object: BigInt(start[1]) },
      endLocation: { group: BigInt(end[0]), object: BigInt(end[1]) } }, o.order);
  }
  joining(sub: bigint, joiningStart: number, o: { absolute?: boolean; order?: bigint } = {}): bigint {
    return this.fetch({ fetchType: o.absolute ? 0x3 : 0x2, joiningRequestId: sub, joiningStart: BigInt(joiningStart) }, o.order);
  }
  /** As the session: the library's own range arithmetic from the saved Joining Location; none saved throws. */
  resolveJoiningFetch(id: bigint) {
    const q = this.fetches.get(id)!.q;
    if (q.fetchType === 0x1) throw new Error(`request ${id} is not a joining fetch`);
    const at = this.joiningLocations.get(q.joiningRequestId);
    if (!at) throw new Error(`subscription ${q.joiningRequestId} has no saved Joining Location`);
    return resolveJoiningFetchRange({ fetchType: q.fetchType, joiningStart: q.joiningStart }, at);
  }
  async acceptFetch(id: bigint, o: FetchAcceptOptions) { this.fetches.get(id)!.ok = o; }
  async rejectFetch(id: bigint, code: bigint, reason: string) { this.fetches.get(id)!.error = { code, reason }; }
  async openFetchStream(id: bigint) { this.fetches.get(id)!.bytes.push(...encodeFetchHeader18(id)); return id; }
  /** Each item encoded as the session encodes it, threading the prior Object (§11.4.4). */
  private write(id: bigint, encode: (r: FetchRec) => { bytes: Uint8Array; nextPrior: FetchObjectPrior18 }) {
    const r = this.fetches.get(id)!;
    this.fetchWrite(r);
    const { bytes, nextPrior } = encode(r);
    r.bytes.push(...bytes);
    r.prior = nextPrior;
    r.first = false;
  }
  async sendFetchObject(id: bigint, f: FetchObjectFields) { this.write(id, (r) => encodeFetchObject18(f, r.prior, r.first, r.order)); }
  async sendFetchEndOfRange(id: bigint, nonExistent: boolean, group: bigint, object: bigint) {
    this.write(id, (r) => encodeFetchEndOfRange18(nonExistent, group, object, r.prior));
  }
  async closeFetchStream(id: bigint) { this.fetches.get(id)!.end = "fin"; }
  async abortIncomingFetch(id: bigint) {
    this.fetches.get(id)!.end = "abort";
    return { status: this.peerCancelled ? "already-terminal" as const : "aborted" as const };
  }
}

type Item = { g: number; o: number; sub?: number; prio?: number; payload?: number[]; unknown?: true };

/** A FETCH response stream as the library's draft-18 decoder reads it: its Request ID, then each item. */
function decodeFetch(r: FetchRec): { requestId: bigint; items: Item[] } {
  const buf = Uint8Array.from(r.bytes);
  const h = decodeFetchHeader18(buf, 0);
  const items: Item[] = [];
  let at = h.bytesRead, prior: FetchObjectPrior18 | undefined, first = true;
  while (at < buf.length) {
    const d = decodeFetchObject18(buf, at, prior, first, r.order);
    const it = d.item;
    if ("nonExistent" in it) {
      assert.equal(it.nonExistent, false);
      items.push({ g: Number(it.groupId), o: Number(it.objectId), unknown: true });
    } else {
      items.push({ g: Number(it.groupId), o: Number(it.objectId), sub: Number(it.subgroupId), prio: it.publisherPriority,
        payload: [...it.payload] });
    }
    assert.ok(d.bytesRead > 0);
    at += d.bytesRead;
    prior = d.nextPrior;
    first = false;
  }
  return { requestId: h.header.requestId, items };
}

// 6 blocks of 12 frames, 2 blocks per group (a GOP of 24): groups 0, 1 and 2.
const samples = Array.from({ length: 48 }, (_, i) => ({ payload: new Uint8Array(900).fill(i), key: i % 24 === 0 }));
const media = new MediaBlocks({ codec: "av01.0.04M.08", width: 2, height: 2, fps: 60, samples }, 12, 0.005, 24);
const RUNGS = [0.15, 0.15, 0.15];
const ALL = Array.from({ length: 6 }, (_, b) => [...blockDatagrams(b, media.objects(b, 0), RUNGS, 2)]).flat();
const at = (track: string, from: [number, number]) => ALL.filter((d) => d.track === track
  && (d.group > from[0] || (d.group === from[0] && d.object >= from[1]))).map((d) => [d.group, d.object]);

async function run(subscribe: (c: FakeConn) => void, plain?: string, take?: (p: FecPublisher) => void): Promise<FakeConn> {
  const c = new FakeConn();
  const pub = new FecPublisher({ url: "", namespace: "ns", media, catalog: new Uint8Array([1]), rungs: RUNGS,
    blocks: 6, log: () => {}, plain });
  pub.attach(c as unknown as MoqtConnection);
  take?.(pub);
  subscribe(c);
  await pub.serve();
  await pub.done;
  await pub.stop();
  return c;
}

const sentTo = (c: FakeConn, id: bigint) =>
  c.datagrams.filter((d) => d.alias === c.accepted.get(id)!.alias).map((d) => [Number(d.group), Number(d.object)]);

test("filters: subscriptions made in group 0's second block get what their filter selects", async () => {
  const ids: Record<string, bigint> = {};
  const c = await run((c) => {
    ids.first = c.subscribe("src");
    c.onDatagram = (d) => {
      // block 1's first source datagram: group 0, object 256
      if (ids.next === undefined && d.group === 0n && d.object === 256n) {
        ids.next = c.subscribe("rep1", { type: "NextGroupStart" });
        ids.largest = c.subscribe("rep2", { type: "LargestObject" });
        ids.abs = c.subscribe("src", { type: "AbsoluteStart", startGroup: 2n, startObject: 0n });
        ids.whole = c.subscribe("rep3");
      }
    };
  });
  const rep1 = ALL.filter((d) => d.track === "rep1" && d.group === 0);
  // SUBSCRIBE_OK reports the last object each track sent: block 0's
  assert.deepEqual(c.accepted.get(ids.next)!.largest, { group: 0n, object: BigInt(rep1.filter((d) => d.object < 256).at(-1)!.object) });
  assert.equal(c.accepted.get(ids.first)!.largest, undefined);
  assert.deepEqual(sentTo(c, ids.first), at("src", [0, 0]));
  assert.deepEqual(sentTo(c, ids.next), at("rep1", [1, 0]));                       // not block 1: it is mid-group
  // LargestObject and no filter open after block 0's repair, but block 1's source has started:
  // both start at block 2 (group 1), not with block 1's repair
  assert.deepEqual(sentTo(c, ids.largest), at("rep2", [1, 0]));
  assert.deepEqual(sentTo(c, ids.abs), at("src", [2, 0]));
  assert.deepEqual(sentTo(c, ids.whole), at("rep3", [1, 0]));
});

test("join: src and the rungs subscribed mid-block start at the same block start; AbsoluteStart where it says", async () => {
  const ids: Record<string, bigint> = {};
  const c = await run((c) => {
    c.onDatagram = (d) => {
      // block 3's third source datagram (group 1, object 258), with no subscriber on the rungs yet
      if (ids.src === undefined && d.group === 1n && d.object === 258n) {
        ids.src = c.subscribe("src", { type: "LargestObject" });
        ids.rep1 = c.subscribe("rep1", { type: "LargestObject" });
        ids.rep2 = c.subscribe("rep2");
        ids.abs = c.subscribe("rep3", { type: "AbsoluteStart", startGroup: 1n, startObject: 256n });
      }
    };
    c.subscribe("src");
  });
  assert.deepEqual(c.accepted.get(ids.src)!.largest, { group: 1n, object: 258n });
  assert.deepEqual(sentTo(c, ids.src), at("src", [2, 0]));          // block 4, not the rest of block 3
  assert.deepEqual(sentTo(c, ids.rep1), at("rep1", [2, 0]));        // block 3's repair is still to come: skipped
  assert.deepEqual(sentTo(c, ids.rep2), at("rep2", [2, 0]));
  assert.deepEqual(sentTo(c, ids.abs), at("rep3", [1, 256]));       // block 3's repair
});

test("filters: the catalog's group at SUBSCRIBE is after the Largest Object, so NextGroupStart takes it", async () => {
  const c = new FakeConn();
  const pub = new FecPublisher({ url: "", namespace: "ns", media, catalog: new Uint8Array([1]), rungs: [], blocks: 0,
    log: () => {} });
  pub.attach(c as unknown as MoqtConnection);
  await pub.serve();
  const a = c.subscribe("catalog");
  await new Promise((r) => setTimeout(r, 5));
  const b = c.subscribe("catalog", { type: "NextGroupStart" });
  await new Promise((r) => setTimeout(r, 5));
  assert.deepEqual(c.accepted.get(b)!.largest, { group: 0n, object: 0n });
  assert.deepEqual(c.subgroups.map((s) => [s.alias, s.group]), [[c.accepted.get(a)!.alias, 0n], [c.accepted.get(b)!.alias, 1n]]);
  await pub.stop();
});

test("requestedFilter and subscribeOkParams: the draft-18 parameters", () => {
  assert.equal(requestedFilter(params()), undefined);
  assert.deepEqual(requestedFilter(params({ type: "AbsoluteStart", startGroup: 7n, startObject: 3n })),
    { type: "AbsoluteStart", startGroup: 7n, startObject: 3n });
  assert.deepEqual(filterWindow({ type: "NextGroupStart" }, { group: 4n, object: 9n }).start, { group: 5n, object: 0n });
  assert.deepEqual(filterWindow({ type: "NextGroupStart" }, undefined).start, { group: 0n, object: 0n });
  assert.equal(subscribeOkParams(undefined).size, 0);
  assert.deepEqual(subscribeOkParams({ group: 2n, object: 5n }).get(MessageParam.LARGEST_OBJECT), [{ group: 2n, object: 5n }]);
});

test("plain track: a stream per group, FIRST_OBJECT and FIN, joined at a group start; the frames' LOC properties", async () => {
  const ids: Record<string, bigint> = {};
  const c = await run((c) => {
    ids.first = c.subscribe("video");
    c.onObject = (d) => {
      // at block 1's first frame (group 0's second block)
      if (ids.late === undefined && d.group === 0n && d.object === 12n) {
        ids.late = c.subscribe("video", { type: "LargestObject" });
        ids.next = c.subscribe("video", { type: "NextGroupStart" });
        ids.abs = c.subscribe("video", { type: "AbsoluteStart", startGroup: 1n, startObject: 5n });
      }
    };
  }, "video");
  const streams = (id: bigint) => c.streams.filter((s) => s.alias === c.accepted.get(id)!.alias)
    .map((s) => [Number(s.group), s.firstObject, s.objects.map(Number), s.end]);
  const all = Array.from({ length: 24 }, (_, i) => i);
  assert.deepEqual(streams(ids.first), [[0, true, all, "fin"], [1, true, all, "fin"], [2, true, all, "fin"]]);
  // block 1's objects (13..23) are in LargestObject's window, but the stream waits for the next group start
  assert.deepEqual(c.accepted.get(ids.late)!.largest, { group: 0n, object: 12n });
  assert.deepEqual(streams(ids.late), [[1, true, all, "fin"], [2, true, all, "fin"]]);
  assert.deepEqual(streams(ids.next), [[1, true, all, "fin"], [2, true, all, "fin"]]);
  assert.deepEqual(streams(ids.abs), [[1, false, all.slice(5), "fin"], [2, true, all, "fin"]]);
  // every object carries its LOC properties (their bytes: test/plain.test.ts)
  for (const st of c.streams) assert.equal(st.props.length, st.objects.length);
});

// Pacing: 4 blocks of 12 frames at 100 ms a block, a group per block.
const slowSamples = samples.map((s, i) => ({ ...s, key: i % 12 === 0 }));
const slow = new MediaBlocks({ codec: "av01.0.04M.08", width: 2, height: 2, fps: 60, samples: slowSamples }, 12, 0.1, 12);

async function paced(o: { paceSource: number; paceRepair: number; lateMs?: number; blocks?: number }, setup: (c: FakeConn) => void) {
  const c = new FakeConn();
  const lines: string[] = [];
  const pub = new FecPublisher({ url: "", namespace: "ns", media: slow, catalog: new Uint8Array([1]), rungs: RUNGS,
    blocks: 4, log: (l) => lines.push(l), ...o });
  pub.attach(c as unknown as MoqtConnection);
  const ids = ["src", "rep1", "rep2", "rep3"].map((t) => c.subscribe(t));
  await new Promise((r) => setTimeout(r, 0));
  setup(c);
  const t0 = performance.now();
  await pub.serve();
  await pub.done;
  await pub.stop();
  const track = new Map(ids.map((id, i) => [c.accepted.get(id)!.alias, ["src", "rep1", "rep2", "rep3"][i]]));
  const sent = c.datagrams.map((d, i) => ({ track: track.get(d.alias)!, block: Number(d.group), at: c.times[i] - t0 }));
  return { pub, sent, lines };
}

test("pacing: a block's slow repair doesn't delay the next block's source", async () => {
  // every repair datagram takes 15 ms to write: after the block's 50 ms of source, its 3 x 2 repair
  // datagrams one after the other would end past the next block's slot
  // Wall clock, loose on purpose for loaded machines: each block starts about 45 ms after its slot.
  // A block's repair holding up the next block's source adds about 40 ms a block, so over 8 blocks
  // the last ones start 230 to 300 ms late.
  const slackMs = 150;
  const blocks = 8;
  const { pub, sent, lines } = await paced({ paceSource: 0.5, paceRepair: 0.4, lateMs: slackMs, blocks },
    (c) => { c.delay = (d) => (d.alias === c.accepted.get(0n)!.alias ? 0 : 15); });
  for (let b = 0; b < blocks; b++) {
    // at most the three rungs' writes in progress ahead of it
    const first = sent.find((d) => d.track === "src" && d.block === b)!;
    assert.ok(first.at - b * 100 < slackMs, `block ${b}'s source started ${first.at - b * 100} ms after its slot`);
  }
  assert.equal(pub.blocksStarted.late, 0);
  // every datagram written: no two writes at once
  assert.equal(sent.length, blocks * (sent.filter((d) => d.block === 0).length));
  for (const t of ["src", "rep1", "rep2", "rep3"]) assert.equal(pub.counters.get(t)!.failed, 0);
  assert.equal(lines.filter((l) => l.startsWith("LATE")).length, 0);
  assert.match(pub.summary(), /^blocks 8 late 0 /);
});

test("pacing: within a block the source goes first, and each rung sends its blocks in order", async () => {
  const { sent } = await paced({ paceSource: 0.5, paceRepair: 0.4 },
    (c) => { c.delay = (d) => (d.alias === c.accepted.get(0n)!.alias ? 0 : 15); });
  for (let b = 0; b < 4; b++) {
    const lastSrc = sent.map((d) => d.track === "src" && d.block === b).lastIndexOf(true);
    const firstRep = sent.findIndex((d) => d.track !== "src" && d.block === b);
    assert.ok(lastSrc >= 0 && firstRep > lastSrc, `block ${b}: repair before the end of its source`);
  }
  for (const t of ["rep1", "rep2", "rep3"]) {
    const blocks = sent.filter((d) => d.track === t).map((d) => d.block);
    assert.deepEqual(blocks, [...blocks].sort((x, y) => x - y));
    assert.deepEqual([...new Set(blocks)], [0, 1, 2, 3]);
  }
});

test("pacing: a block whose source starts late is logged and counted", async () => {
  // block 0's source datagrams take 15 ms each to write: its source runs past block 1's slot
  const { pub, lines } = await paced({ paceSource: 0.5, paceRepair: 0.4 },
    (c) => { c.delay = (d) => (d.alias === c.accepted.get(0n)!.alias && d.group === 0n ? 15 : 0); });
  assert.ok(pub.blocksStarted.late >= 1);
  assert.match(lines.find((l) => l.startsWith("LATE")) ?? "", /^LATE block 1: source starts \d+ ms after its slot$/);
  assert.match(pub.summary(), new RegExp(`^blocks 4 late ${pub.blocksStarted.late} \\(max \\d+ ms after the slot\\); `));
});

test("lifecycle: a subscription closed while a datagram is written doesn't cost the next one that datagram", async () => {
  const ids: Record<string, bigint> = {};
  const c = await run((c) => {
    ids.a = c.subscribe("src");
    ids.b = c.subscribe("src");
    c.onDatagram = (d) => { if (d.alias === c.accepted.get(ids.a)?.alias && d.object === 0n) c.onSubscribeClosed!(ids.a); };
  });
  assert.deepEqual(sentTo(c, ids.a), [[0, 0]]);
  assert.deepEqual(sentTo(c, ids.b), at("src", [0, 0]));
});

test("lifecycle: a plain subscription closed while its stream opens gets no object, and the stream is reset", async () => {
  const ids: Record<string, bigint> = {};
  const c = await run((c) => {
    ids.v = c.subscribe("video");
    c.onOpen = () => { if (c.streams.length === 0) c.onSubscribeClosed!(ids.v); };
  }, "video");
  assert.deepEqual(c.streams.map((s) => [s.objects.length, s.end]), [[0, "reset"]]);
});

test("lifecycle: stop() doesn't wait for ever on a plain write that never completes", async () => {
  const c = new FakeConn();
  const lines: string[] = [];
  const pub = new FecPublisher({ url: "", namespace: "ns", media, catalog: new Uint8Array([1]), rungs: RUNGS,
    plain: "video", stopWaitMs: 100, log: (l) => lines.push(l) });
  pub.attach(c as unknown as MoqtConnection);
  c.subscribe("video");
  c.objectWrite = () => (c.subgroups.length >= 3 ? new Promise<void>(() => {}) : undefined);
  await pub.serve();
  await new Promise((r) => setTimeout(r, 50));
  const t = performance.now();
  await pub.stop();
  assert.ok(performance.now() - t < 1000);
  assert.ok(lines.includes("STOP sending still pending; resetting the plain streams"));
  assert.deepEqual(c.streams.map((s) => s.end), ["reset"]);
});

// The catalog's FETCH (draft 18 §10.12). Each catalog SUBSCRIBE starts a new group, so n subscriptions
// leave groups 0..n-1, subscription i with the Joining Location {i-1, 0} (none for the first).
const CATALOG = new Uint8Array([0xca, 0xfe]);
const settle = () => new Promise((r) => setTimeout(r, 1));
/** Stopped at the end even when a test fails before its own stop(): the catalog timer would keep the run alive. */
const live: FecPublisher[] = [];
after(() => Promise.all(live.map((p) => p.stop())));

async function catalogPub(groups: number, o: { plain?: string; rungs?: number[] } = {}) {
  const c = new FakeConn();
  const lines: string[] = [];
  const pub = new FecPublisher({ url: "", namespace: "ns", media, catalog: CATALOG, rungs: o.rungs ?? [], blocks: 0,
    catalogIntervalS: 3600, plain: o.plain, log: (l) => lines.push(l) });
  pub.attach(c as unknown as MoqtConnection);
  live.push(pub);
  await pub.serve();
  const subs: bigint[] = [];
  for (let i = 0; i < groups; i++) { subs.push(c.subscribe("catalog")); await settle(); }
  return { c, pub, lines, subs };
}

/** What FETCH id got: its error code, or FETCH_OK's End Location, the decoded items and how the stream ended. */
async function got(c: FakeConn, id: bigint) {
  await settle();
  const r = c.fetches.get(id)!;
  if (r.error) return { error: r.error.code, bytes: r.bytes.length };
  const d = decodeFetch(r);
  assert.equal(d.requestId, id);
  const e = r.ok!.endLocation!;
  return { ok: [Number(e.group), Number(e.object)], eot: r.ok!.endOfTrack, items: d.items, end: r.end };
}
const obj = (g: number) => ({ g, o: 0, sub: 0, prio: 128, payload: [0xca, 0xfe] });
const lost = (g: number) => ({ g, o: 0, unknown: true as const });
const catalogStreams = (c: FakeConn, id: bigint) =>
  c.streams.filter((s) => s.alias === c.accepted.get(id)!.alias).map((s) => [Number(s.group), s.objects.map(Number), s.end]);

test("catalog FETCH: a Joining FETCH is answered from the Joining Location, contiguous with the subscription", async () => {
  const { c, pub, lines } = await catalogPub(3);
  const s = c.subscribe("catalog");
  await settle();
  // Largest is now group 3, the subscription's own: the join still ends at its Joining Location {2, 0}
  const f = c.joining(s, 0);
  await settle();
  assert.deepEqual(c.accepted.get(s)!.largest, { group: 2n, object: 0n });
  assert.deepEqual(await got(c, f), { ok: [2, 1], eot: 0, items: [obj(2)], end: "fin" });
  assert.deepEqual(catalogStreams(c, s), [[3, [0], "fin"]]);
  assert.ok(lines.includes(`FETCH ${f} catalog joining 2.0..2.1 served 1 end 2.1`), lines.join("\n"));
  assert.deepEqual(pub.fetches, { served: 1, refused: 0, failed: 0, cancelled: 0 });
  assert.match(pub.summary(), /; fetch served 1 refused 0 failed 0 cancelled 0$/);
  await pub.stop();
});

test("catalog FETCH: a Joining FETCH released while its SUBSCRIBE_OK goes out is answered before the subscription's group", async () => {
  const { c, pub } = await catalogPub(3);
  let f = -1n;
  c.onAccept = (id) => { if (f < 0n) f = c.joining(id, 0); };
  const s = c.subscribe("catalog");
  await settle();
  assert.deepEqual(await got(c, f), { ok: [2, 1], eot: 0, items: [obj(2)], end: "fin" });
  assert.deepEqual(catalogStreams(c, s), [[3, [0], "fin"]]);
  await pub.stop();
});

test("catalog FETCH: a Joining FETCH before any catalog group is INVALID_RANGE, and the subscription still gets group 0", async () => {
  const { c, pub, subs: [s] } = await catalogPub(0).then(async (p) => {
    let f = -1n;
    p.c.onAccept = (id) => { f = p.c.joining(id, 0); };
    const s = p.c.subscribe("catalog");
    await settle();
    assert.deepEqual(await got(p.c, f), { error: RequestError18.INVALID_RANGE, bytes: 0 });
    return { ...p, subs: [s] };
  });
  assert.deepEqual(catalogStreams(c, s), [[0, [0], "fin"]]);
  assert.deepEqual(pub.fetches, { served: 0, refused: 1, failed: 0, cancelled: 0 });
  await pub.stop();
});

test(`catalog FETCH: past the last ${CATALOG_FETCH_GROUPS} groups, one End of Unknown Range; ascending first, descending last`, async () => {
  const n = CATALOG_FETCH_GROUPS + 2;
  const { c, pub, subs } = await catalogPub(n);
  // the last subscription joined at {n-2, 0}; Largest is n-1, so groups n-16..n-2 are served
  const s = subs.at(-1)!;
  const oldest = n - CATALOG_FETCH_GROUPS;
  const held = Array.from({ length: CATALOG_FETCH_GROUPS - 1 }, (_, i) => obj(oldest + i));
  const end = [n - 2, 1];
  assert.deepEqual(await got(c, c.joining(s, 0, { absolute: true })), { ok: end, eot: 0, items: [lost(oldest - 1), ...held], end: "fin" });
  assert.deepEqual(await got(c, c.joining(s, 100)), { ok: end, eot: 0, items: [lost(oldest - 1), ...held], end: "fin" });
  assert.deepEqual(await got(c, c.joining(s, 0, { absolute: true, order: 2n })),
    { ok: end, eot: 0, items: [...[...held].reverse(), lost(0)], end: "fin" });
  // GROUP_ORDER 1 is Ascending, as no parameter is
  assert.deepEqual((await got(c, c.joining(s, 0, { absolute: true, order: 1n }))).items, [lost(oldest - 1), ...held]);
  assert.deepEqual((await got(c, c.joining(s, CATALOG_FETCH_GROUPS - 2))).items, held);
  assert.deepEqual((await got(c, c.joining(s, CATALOG_FETCH_GROUPS - 1))).items, [lost(oldest - 1), ...held]);
  await pub.stop();
});

test("catalog FETCH: an Absolute Joining FETCH starting after the Joining Location is INVALID_RANGE", async () => {
  const { c, pub, subs } = await catalogPub(4);
  const s = subs.at(-1)!;
  assert.deepEqual(await got(c, c.joining(s, 2, { absolute: true })), { ok: [2, 1], eot: 0, items: [obj(2)], end: "fin" });
  assert.deepEqual(await got(c, c.joining(s, 3, { absolute: true })), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  await pub.stop();
});

test("catalog FETCH: standalone, the whole group, past the Largest Object, after it, and End before Start", async () => {
  const { c, pub } = await catalogPub(4);
  const L = 3;
  assert.deepEqual(await got(c, c.standalone("catalog", [L, 0], [L, 0])), { ok: [L, 1], eot: 0, items: [obj(L)], end: "fin" });
  assert.deepEqual(await got(c, c.standalone("catalog", [L - 1, 0], [L + 5, 0])), { ok: [L, 1], eot: 0, items: [obj(L - 1), obj(L)], end: "fin" });
  assert.deepEqual(await got(c, c.standalone("catalog", [0, 0], [L - 1, 0])), { ok: [L - 1, 0], eot: 0, items: [0, 1, 2].map(obj), end: "fin" });
  assert.deepEqual(await got(c, c.standalone("catalog", [L, 1], [L, 2])), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  assert.deepEqual(await got(c, c.standalone("catalog", [L + 1, 0], [L + 1, 1])), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  assert.deepEqual(await got(c, c.standalone("catalog", [2, 0], [1, 1])), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  // nothing in the range: the header, then FIN
  assert.deepEqual(await got(c, c.standalone("catalog", [1, 1], [1, 3])), { ok: [1, 3], eot: 0, items: [], end: "fin" });
  await pub.stop();
});

test("catalog FETCH: another track is NOT_SUPPORTED, an unknown one DOES_NOT_EXIST, a closed join INVALID_JOINING_REQUEST_ID", async () => {
  const { c, pub, subs, lines } = await catalogPub(2, { plain: "video", rungs: RUNGS });
  const src = c.subscribe("src");
  const video = c.subscribe("video");
  await settle();
  const refused = async (id: bigint) => (await got(c, id)).error;
  for (const t of ["src", "rep1", "video"]) assert.equal(await refused(c.standalone(t, [0, 0], [0, 1])), RequestError18.NOT_SUPPORTED);
  assert.equal(await refused(c.joining(src, 0)), RequestError18.NOT_SUPPORTED);
  assert.equal(await refused(c.joining(video, 0)), RequestError18.NOT_SUPPORTED);
  assert.equal(await refused(c.standalone("audio", [0, 0], [0, 1])), RequestError18.DOES_NOT_EXIST);
  assert.equal(await refused(c.standalone("catalog", [0, 0], [0, 1], { ns: "other" })), RequestError18.DOES_NOT_EXIST);
  assert.equal(await refused(c.joining(99n, 0)), RequestError18.INVALID_JOINING_REQUEST_ID);
  c.onSubscribeClosed!(subs[1]);
  assert.equal(await refused(c.joining(subs[1], 0)), RequestError18.INVALID_JOINING_REQUEST_ID);
  await settle();
  for (const r of c.fetches.values()) assert.equal(r.bytes.length, 0);
  assert.deepEqual(pub.fetches, { served: 0, refused: 9, failed: 0, cancelled: 0 });
  assert.ok(lines.includes("FETCH 5 refused: FETCH served for catalog only, not rep1"), lines.join("\n"));
  await pub.stop();
});

test("catalog FETCH: a failed write resets the FETCH, never FIN; a peer's cancel counts apart; the blocks go on", async () => {
  const ids: Record<string, bigint> = {};
  let pub!: FecPublisher;
  const c = await run((c) => {
    ids.cat = c.subscribe("catalog");
    ids.src = c.subscribe("src");
    c.onDatagram = (d) => {
      if (ids.failed !== undefined || d.object !== 0n || d.group !== 0n) return;
      c.fetchWrite = () => { throw new Error("stream reset by peer"); };
      ids.failed = c.standalone("catalog", [0, 0], [0, 1]);
    };
    c.onObject = () => {};
  }, undefined, (p) => { pub = p; });
  assert.deepEqual(await got(c, ids.failed), { ok: [0, 1], eot: 0, items: [], end: "abort" });
  assert.deepEqual(sentTo(c, ids.src), at("src", [0, 0]));
  assert.deepEqual(pub.fetches, { served: 0, refused: 0, failed: 1, cancelled: 0 });

  const p = await catalogPub(2);
  p.c.peerCancelled = true;
  p.c.fetchWrite = () => { throw new Error("STOP_SENDING"); };
  const f = p.c.joining(p.subs[1], 0);
  await settle();
  assert.equal(p.c.fetches.get(f)!.end, "abort");
  assert.deepEqual(p.pub.fetches, { served: 0, refused: 0, failed: 0, cancelled: 1 });
  assert.ok(p.lines.includes(`FETCH ${f} catalog joining 0.0..0.1 cancelled by the peer: STOP_SENDING`), p.lines.join("\n"));
  await p.pub.stop();
});

test("catalog FETCH: the response's bytes, worked out by hand from draft 18 §11.4.4", async () => {
  // groups 0..17, the last 16 held (2..17): the marker's group then differs from any delta to it
  const n = CATALOG_FETCH_GROUPS + 2;
  const { c, pub } = await catalogPub(n);
  // FETCH_HEADER: Type 0x05, Request ID; one-byte vi64s below 128 (§1.4.1)
  // End of Unknown Range: Serialization Flags 0x10C as a two-byte vi64 (0x81 0x0C), Group, Object,
  // and draft 18's zero Payload Length (§11.4.4.2)
  // An object: Flags 0x1F (Subgroup ID present 0x03, Object ID Delta 0x04, Group ID Delta 0x08,
  // Priority 0x10), Group ID Delta, Subgroup ID 0, Object ID 0 (absolute: a Group ID Delta is present),
  // Priority 128, Payload Length 2, the payload (§11.4.4.1)
  const object = (groupDelta: number) => [0x1f, groupDelta, 0, 0, 0x80, 2, 0xca, 0xfe];
  const asc = c.standalone("catalog", [0, 0], [n, 0]);
  const desc = c.standalone("catalog", [0, 0], [n, 0], { order: 2n });
  await settle();
  // ascending: the marker first, at {1, 0}; group 2 then follows the marker with delta 2 - 1 - 1 = 0, and so each next group
  assert.deepEqual(c.fetches.get(asc)!.bytes, [0x05, Number(asc), 0x81, 0x0c, 1, 0, 0,
    ...Array.from({ length: n - 2 }, () => object(0)).flat()]);
  // descending: the first object carries its absolute group (17), each next one the delta 17 - 16 - 1 = 0; the marker last,
  // with its absolute Group 0 (a delta from group 2 would be 2 - 0 - 1 = 1)
  assert.deepEqual(c.fetches.get(desc)!.bytes, [0x05, Number(desc), ...object(n - 1),
    ...Array.from({ length: n - 3 }, () => object(0)).flat(), 0x81, 0x0c, 0, 0, 0]);
  assert.deepEqual(c.fetches.get(asc)!.ok!.endLocation, { group: BigInt(n - 1), object: 1n });
  await pub.stop();
});
