// The publisher against a stand-in MoqtConnection: SUBSCRIBE filters and the Largest Object in
// SUBSCRIBE_OK, the catalog's FETCH, and FETCH for `src` and the rungs, without a relay.
//
//   node --test test/publisher.test.ts

import assert from "node:assert/strict";
import { after, mock, test } from "node:test";
import { decodeFetchHeader18, decodeFetchObject18, encodeFetchEndOfRange18, encodeFetchHeader18, encodeFetchObject18,
  MessageParam, RequestError18, resolveJoiningFetchRange, vi64EncodingLength, writeVi64, type Fetch, type FetchAcceptOptions,
  type FetchObjectFields, type FetchObjectPrior18, type GroupOrder, type SubscriptionFilter } from "@openmoq/transport";
import type { MoqtConnection } from "@openmoq/webtransport";
import { MediaBlocks, unpackLocObject } from "../src/media.ts";
import { BlockCollector } from "../src/collector.ts";
import { blockDatagrams, fecCatalog, SOURCE_TRACK, type Datagram } from "../src/producer.ts";
import { CODEC_ISAL, CODEC_SWIF, parseRepairObject } from "fec-decoder/src/wire.ts";
import { xFecCodec, type CoderName } from "fec-decoder/src/catalog.ts";
import { CATALOG_FETCH_GROUPS, FETCH_STALL_S, FecPublisher } from "../src/publisher.ts";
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
  state: "pending" | "transferring" | "completed";
  /** The peer has cancelled it: the session no longer knows it, and a write to it fails. */
  cancelled?: boolean;
  /** FETCH_OK and FETCH_HEADER, in the order they went out. */
  events: ("ok" | "header")[];
  /** Each object written: when (Date.now()) and its payload bytes. */
  writes: { at: number; bytes: number }[];
}

type FetchStep = "accept" | "open" | "write" | "close";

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
  /** Awaited at each step of a FETCH's answer: return a promise that doesn't settle to hold it there. */
  fetchStep: (step: FetchStep, id: bigint) => Promise<void> | void = () => {};
  /** The fetch Largest Location provider the publisher installed. */
  fetchLargest?: (id: bigint) => Location | null;
  /** As the session: an incoming FETCH's state; none once the peer has cancelled it. */
  session = { getIncomingFetch: (id: bigint) => {
    const r = this.fetches.get(id);
    return r && !r.cancelled ? { state: r.state } : undefined;
  } };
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
  /** Each datagram's payload, in the order of `datagrams`. */
  payloads: Uint8Array[] = [];
  async sendDatagram(alias: bigint, group: bigint, object: bigint, payload?: Uint8Array) {
    if (this.writing) throw new Error("Invalid state: WritableStream is locked");
    const d = { alias, group, object };
    const at = performance.now();
    const ms = this.delay(d);
    this.writing = true;
    try { if (ms) await new Promise((r) => setTimeout(r, ms)); } finally { this.writing = false; }
    this.onDatagram(d);
    this.datagrams.push(d);
    if (payload) this.payloads.push(payload);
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
    this.fetches.set(id, { q, order: groupOrder === 2n ? "descending" : "ascending", bytes: [], first: true, state: "pending",
      events: [], writes: [] });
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
  setFetchLargestLocationProvider(p: (id: bigint) => Location | null) { this.fetchLargest = p; }
  /** The peer cancels FETCH id. */
  cancel(id: bigint) { this.fetches.get(id)!.cancelled = true; }
  async acceptFetch(id: bigint, o: FetchAcceptOptions) {
    await this.fetchStep("accept", id);
    const r = this.fetches.get(id)!;
    r.ok = o;
    r.state = "transferring";
    r.events.push("ok");
  }
  async rejectFetch(id: bigint, code: bigint, reason: string) { this.fetches.get(id)!.error = { code, reason }; }
  async openFetchStream(id: bigint) {
    await this.fetchStep("open", id);
    const r = this.fetches.get(id)!;
    r.bytes.push(...encodeFetchHeader18(id));
    r.events.push("header");
    return id;
  }
  /** Each item encoded as the session encodes it, threading the prior Object (§11.4.4). */
  private write(id: bigint, encode: (r: FetchRec) => { bytes: Uint8Array; nextPrior: FetchObjectPrior18 }) {
    const r = this.fetches.get(id)!;
    this.fetchWrite(r);
    if (r.cancelled) throw new Error("STOP_SENDING");
    const { bytes, nextPrior } = encode(r);
    r.bytes.push(...bytes);
    r.prior = nextPrior;
    r.first = false;
  }
  async sendFetchObject(id: bigint, f: FetchObjectFields) {
    await this.fetchStep("write", id);
    this.write(id, (r) => encodeFetchObject18(f, r.prior, r.first, r.order));
    this.fetches.get(id)!.writes.push({ at: Date.now(), bytes: f.payload.length });
  }
  async sendFetchEndOfRange(id: bigint, nonExistent: boolean, group: bigint, object: bigint) {
    await this.fetchStep("write", id);
    this.write(id, (r) => encodeFetchEndOfRange18(nonExistent, group, object, r.prior));
  }
  async closeFetchStream(id: bigint) {
    await this.fetchStep("close", id);
    const r = this.fetches.get(id)!;
    r.end = "fin";
    r.state = "completed";
  }
  async abortIncomingFetch(id: bigint) {
    const r = this.fetches.get(id)!;
    r.end = "abort";
    r.state = "completed";
    return { status: this.peerCancelled || r.cancelled ? "already-terminal" as const : "aborted" as const };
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

for (const [coder, codec] of [[undefined, CODEC_ISAL], ["isal", CODEC_ISAL], ["swif", CODEC_SWIF]] as const) {
  test(`coder ${coder ?? "(default)"}: the catalog's x-fec and every src and repair datagram carry codec ${codec}, and lost source comes back`, async () => {
    const c = new FakeConn();
    const catalog = fecCatalog(media.catalogMedia(), { nObjects: 12, gapS: 0.005, rungs: RUNGS, plain: null, coder: coder ?? "isal" });
    const src = JSON.parse(new TextDecoder().decode(catalog)).tracks.find((t: { packaging: string }) => t.packaging === "x-fec-source");
    assert.equal(xFecCodec(src["x-fec"]), codec);
    const pub = new FecPublisher({ url: "", namespace: "ns", media, catalog, rungs: RUNGS,
      blocks: 6, log: () => {}, coder: coder as CoderName | undefined });
    pub.attach(c as unknown as MoqtConnection);
    const ids = new Map(["src", "rep1", "rep2", "rep3"].map((t) => [c.subscribe(t), t]));
    await pub.serve();
    await pub.done;
    await pub.stop();
    const track = new Map([...ids].map(([id, t]) => [c.accepted.get(id)!.alias, t]));
    assert.equal(c.payloads.length, c.datagrams.length);
    assert.ok(c.payloads.every((p) => parseRepairObject(p).codec === codec));
    const col = new BlockCollector(media.blocksPerGroup);
    c.datagrams.forEach((d, i) => {
      const t = track.get(d.alias)!;
      if (t === SOURCE_TRACK && Number(d.object) % 256 % 3 === 1) return;   // every third source symbol lost
      col.add(t, Number(d.group), Number(d.object), c.payloads[i]);
    });
    assert.ok(col.blockIds().length > 0);
    for (const b of col.blockIds()) {
      const r = col.decode(b);
      assert.equal(r.status, "recovered", r.status === "lost" ? `block ${b}: ${r.reason}` : "");
      if (r.status === "recovered") {
        r.objects.forEach((o, i) => assert.equal(Buffer.compare(unpackLocObject(o).payload, media.payloads(b)[i]), 0, `block ${b} frame ${i}`));
      }
    }
  });
}

test("an unknown coder is refused when the publisher is made", () => {
  assert.throws(() => new FecPublisher({ url: "", namespace: "ns", media, catalog: new Uint8Array([1]), rungs: RUNGS,
    coder: "zfec" as CoderName }), RangeError);
});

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
  // and the zero Payload Length @openmoq 0.7.0 writes (README, "Known issue")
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

// FETCH for `src` and the rungs, answered from the window of the datagrams sent. `seen` is every
// datagram as the publisher sent it (dropped ones included), its block worked out from the address;
// `at` runs at each one, once it is in the window. The window is in blocks; fetchKbps is high enough
// that pacing doesn't show unless a test sets it. The pacer reads Date.now, which mockClock mocks. A
// test's leading comment names the Python tests it matches (`tests/test_fetch_server.py`,
// `tests/test_fetch_objects.py`, `tests/test_catalog_fetch.py`).
type Seen = Datagram & { block: number };
interface MediaRun { c: FakeConn; pub: FecPublisher; lines: string[]; seen: Seen[] }
interface MediaOptions {
  window?: number; rungs?: number[]; media?: MediaBlocks; blocks?: number; fetchKbps?: number; fetchShare?: number; plain?: string;
  coder?: CoderName;
  at?: (d: Seen, r: MediaRun) => void; drop?: (d: Datagram) => boolean;
  /** Runs before the blocks start. */
  setup?: (r: MediaRun) => void;
}

async function mediaPub(o: MediaOptions = {}): Promise<MediaRun> {
  const m = o.media ?? media;
  const r = { c: new FakeConn(), lines: [], seen: [] } as unknown as MediaRun;
  r.pub = new FecPublisher({ url: "", namespace: "ns", media: m, catalog: CATALOG, rungs: o.rungs ?? RUNGS, blocks: o.blocks ?? 6,
    catalogIntervalS: 3600, plain: o.plain, coder: o.coder, serveFetch: true, fetchWindowS: (o.window ?? 100) * m.gapS,
    fetchKbps: "fetchKbps" in o ? o.fetchKbps : 1e6, fetchShare: o.fetchShare,
    clock: () => Date.now(), log: (l) => r.lines.push(l),
    drop: (d) => {
      const s = { ...d, block: d.group * m.blocksPerGroup + Math.floor(d.object / 256) };
      r.seen.push(s);
      o.at?.(s, r);
      return o.drop?.(d) ?? false;
    } });
  r.pub.attach(r.c as unknown as MoqtConnection);
  live.push(r.pub);
  o.setup?.(r);
  await r.pub.serve();
  await r.pub.done;
  return r;
}

const item = (d: Datagram) => ({ g: d.group, o: d.object, sub: 0, prio: 128, payload: [...d.payload] });
const marker = (g: number, o: number) => ({ g, o, unknown: true as const });
/** A track's datagrams as sent, in blocks `blocks` (all when absent), as a FETCH response's items. */
const on = (r: MediaRun, track: string, blocks?: number[]) =>
  r.seen.filter((d) => d.track === track && (!blocks || blocks.includes(d.block))).map(item);
/** Descending group order, objects ascending within a group. */
const desc = <T extends { g: number }>(items: T[]) => [...items].sort((a, b) => b.g - a.g);
const lastOn = (r: MediaRun, track: string, block: number) => r.seen.filter((d) => d.track === track && d.block === block).at(-1)!;
const flush = () => new Promise((r) => setImmediate(r));

/** What media FETCH id got once its response has ended or it was refused. */
async function answer(c: FakeConn, id: bigint) {
  const r = c.fetches.get(id)!;
  for (let i = 0; i < 2000 && !r.error && !r.end; i++) await settle();
  if (r.error) return { error: r.error.code, bytes: r.bytes.length };
  const d = decodeFetch(r);
  assert.equal(d.requestId, id);
  const e = r.ok!.endLocation!;
  return { ok: [Number(e.group), Number(e.object)], eot: r.ok!.endOfTrack, items: d.items, end: r.end };
}

/** A gate: `wait` stays pending until `open()`. */
function gate() {
  let open!: () => void;
  const wait = new Promise<void>((r) => { open = r; });
  return { wait, open };
}

/** Hold the given step of every FETCH in `ids` (of every one: true) until the returned function is called. */
function hold(c: FakeConn, step: FetchStep, ids: Set<bigint> | true): () => void {
  const g = gate();
  c.fetchStep = (s, id) => (s === step && (ids === true || ids.has(id)) ? g.wait : undefined);
  return g.open;
}

test("media FETCH: src and each rung, subscribed or not, as sent, groups ascending by default; End of Track 1 after the last block, the catalog's 0", async () => {
  // test_source_fetch_repeats_the_live_track, test_rung_fetch_repeats_the_live_track,
  // test_history_unsubscribed_rung_and_group_per_symbol, test_blocks_within_a_group_by_object_stride,
  // test_serve_fetch_catalog_never_ends_the_track_media_does
  const r = await mediaPub({ setup: ({ c }) => { c.subscribe("catalog"); c.subscribe("src"); } });
  const { c, pub } = r;
  for (const t of ["src", "rep1", "rep2", "rep3"]) {
    assert.deepEqual(on(r, t).map((d) => [d.g, d.o]), ALL.filter((d) => d.track === t).map((d) => [d.group, d.object]));
    const last = r.seen.filter((d) => d.track === t).at(-1)!;
    assert.deepEqual(await answer(c, c.standalone(t, [0, 0], [9, 0])),
      { ok: [last.group, last.object + 1], eot: 1, items: on(r, t), end: "fin" }, t);
  }
  assert.deepEqual((await answer(c, c.standalone("src", [0, 0], [9, 0], { order: 1n }))).items, on(r, "src"));
  assert.deepEqual(await answer(c, c.standalone("catalog", [0, 0], [0, 1])), { ok: [0, 1], eot: 0, items: [obj(0)], end: "fin" });
  const objects = 2 * 60 + 3 * 12;
  assert.deepEqual(pub.mediaFetches, { served: 5, refused: 0, failed: 0, cancelled: 0, queued: 0, objects, beyondWindow: 0 });
  assert.deepEqual(pub.fetches, { served: 1, refused: 0, failed: 0, cancelled: 0 });
  assert.match(pub.summary(), new RegExp(`; fetch served 1 refused 0 failed 0 cancelled 0; media fetch served 5 refused 0 failed 0 `
    + `cancelled 0 queued 0 objects ${objects} beyond-window 0$`));
  assert.ok(r.lines.some((l) => /^FETCH serving on for src and the rungs: window 0\.5 s = 100 blocks of every track, about \d+\.\d MB/.test(l)));
  assert.ok(r.lines.includes("FETCH 2 src standalone 0.0..9.0 served 60 end 2.266"), r.lines.join("\n"));
});

test("media FETCH: a window of two blocks, the unknown range before it, End clamps and exclusive ends, both group orders", async () => {
  // test_history_window_and_end_of_unknown_range, test_whole_group_past_the_window_marker_fits_a_varint,
  // test_end_object_is_exclusive_and_zero_is_the_whole_group, test_blocks_not_yet_produced_are_not_served,
  // test_a_range_outside_the_rung_is_empty
  const r = await mediaPub({ window: 2 });
  const { c, pub } = r;
  // blocks 4 and 5 (group 2) are held; block 3, group 1's second, is the newest that has left
  const src = (from: [number, number], to: [number, number], order?: bigint) => answer(c, c.standalone("src", from, to, { order }));
  const g2 = on(r, "src", [4, 5]);
  assert.deepEqual([lastOn(r, "src", 3).group, lastOn(r, "src", 3).object], [1, 265]);
  assert.deepEqual(await src([0, 0], [9, 0]), { ok: [2, 266], eot: 1, items: [marker(1, 265), ...g2], end: "fin" });
  assert.deepEqual(await src([0, 0], [9, 0], 2n), { ok: [2, 266], eot: 1, items: [...g2, marker(0, 0)], end: "fin" });
  // the window's floor, and one object before it
  assert.deepEqual((await src([2, 0], [9, 0])).items, g2);
  assert.deepEqual((await src([1, 265], [9, 0])).items, [marker(1, 265), ...g2]);
  // End group before the newest evicted one, at it, and after it: the marker at the last asked for
  assert.deepEqual(await src([0, 0], [0, 0]), { ok: [0, 0], eot: 0, items: [marker(0, 265)], end: "fin" });
  assert.deepEqual((await src([0, 0], [1, 0])).items, [marker(1, 265)]);
  assert.deepEqual((await src([0, 0], [2, 0])).items, [marker(1, 265), ...g2]);
  // a rung's whole group: its last object in that group's last block, from the schedule
  assert.deepEqual((await answer(c, c.standalone("rep1", [0, 0], [0, 0]))).items, [marker(0, 257)]);
  assert.deepEqual((await answer(c, c.standalone("rep3", [0, 0], [0, 0]))).items, [marker(0, 261)]);
  // Start at the Largest Object, and one past it
  assert.deepEqual(await src([2, 265], [9, 0]), { ok: [2, 266], eot: 1, items: g2.slice(-1), end: "fin" });
  assert.deepEqual(await src([2, 266], [9, 0]), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  // End inside the held range is answered as asked, exclusive; End before Start is INVALID_RANGE
  assert.deepEqual(await src([2, 0], [2, 5]), { ok: [2, 5], eot: 0, items: g2.slice(0, 5), end: "fin" });
  assert.deepEqual(await src([2, 5], [2, 4]), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  // descending, Start past its group's last object: the marker at the next group's start; at it, at Start
  assert.deepEqual((await src([0, 266], [9, 0], 2n)).items, [...g2, marker(1, 0)]);
  assert.deepEqual((await src([0, 265], [9, 0], 2n)).items, [...g2, marker(0, 265)]);
  // empty: [2.2, 2.2), between block 4's last object and block 5's first, and a rung's range with none of its objects
  assert.deepEqual(await src([2, 2], [2, 2]), { ok: [2, 2], eot: 0, items: [], end: "fin" });
  assert.deepEqual(await src([2, 10], [2, 256]), { ok: [2, 256], eot: 0, items: [], end: "fin" });
  assert.deepEqual(await answer(c, c.standalone("rep1", [2, 100], [2, 200])), { ok: [2, 200], eot: 0, items: [], end: "fin" });
  assert.equal(pub.mediaFetches.refused, 2);
});

test("media FETCH: descending with the window's floor mid-group, the oldest group's held objects then the marker at Start; the bytes worked out by hand", async () => {
  const r = await mediaPub({ window: 3 });
  const { c } = r;
  // blocks 3, 4 and 5 are held: group 1's second block and group 2; block 2 (group 1's first) has left
  assert.deepEqual((await answer(c, c.standalone("src", [0, 0], [9, 0], { order: 2n }))).items,
    [...on(r, "src", [4, 5]), ...on(r, "src", [3]), marker(0, 0)]);
  // ascending from group 1: the marker at block 2's last object 1.9, block 3's first object in the same group, then group 2's
  const f = c.standalone("src", [1, 0], [2, 1]);
  await answer(c, f);
  const p = r.seen.find((d) => d.track === "src")!.payload.length;
  // vi64 (§1.4.1): one byte below 128, two (10 then 14 bits) below 16384
  const len = [0x80 | (p >> 8), p & 0xff];
  const payload = (g: number, o: number) => [...r.seen.find((d) => d.track === "src" && d.group === g && d.object === o)!.payload];
  // FETCH_HEADER; End of Unknown Range 0x10C at 1.9 (its trailing 0: @openmoq 0.7.0, README, "Known issue"); then Flags 0x17
  // (Subgroup ID explicit, Object ID Delta, Priority; no Group ID Delta), Subgroup 0, Object ID Delta 256 - 9 = 247 (0x80 0xf7: the prior advanced to the marker),
  // Priority 128, Payload Length (two bytes), the payload
  const bytes = [0x05, Number(f), 0x81, 0x0c, 1, 9, 0, 0x17, 0, 0x80, 0xf7, 0x80, ...len, ...payload(1, 256)];
  // the rest of block 3, each Object ID Delta 1
  for (let o = 257; o <= 265; o++) bytes.push(0x17, 0, 1, 0x80, ...len, ...payload(1, o));
  // group 2's first object: Flags 0x1F (a Group ID Delta 2 - 1 - 1 = 0 present), Subgroup 0, Object ID 0 (absolute)
  bytes.push(0x1f, 0, 0, 0, 0x80, ...len, ...payload(2, 0));
  assert.deepEqual(c.fetches.get(f)!.bytes, bytes);
});

test("media FETCH: one block per group, descending past the window: the oldest served group's objects, then the marker at Start", async () => {
  const perGroup = new MediaBlocks({ codec: "av01.0.04M.08", width: 2, height: 2, fps: 60, samples: slowSamples }, 12, 0.005, 12);
  const r = await mediaPub({ media: perGroup, blocks: 4, window: 2 });
  // groups 2 and 3 are held. Read in Location order, the marker at Start covers 1.3 up to 2.9, the last object
  // serialized before it, so group 2's served objects below its last as well (README, "The descending marker")
  assert.deepEqual((await answer(r.c, r.c.standalone("src", [1, 3], [9, 0], { order: 2n }))).items,
    [...on(r, "src", [3]), ...on(r, "src", [2]), marker(1, 3)]);
});

test("media FETCH: a window of one block mid-run: the block whose source is out and the one being sent; the oldest leaves once the next source is out", async () => {
  // test_history_window_and_end_of_unknown_range (window span)
  const ids: bigint[] = [];
  const r = await mediaPub({ window: 1, at: (d, { c }) => {
    // block 3's first source datagram: block 2's source is out, block 3's is being sent
    if (d.track === "src" && d.block === 3 && d.object === 256) ids.push(c.standalone("src", [0, 0], [9, 0]));
  } });
  assert.deepEqual(await answer(r.c, ids[0]),
    { ok: [1, 257], eot: 0, items: [marker(0, 265), ...on(r, "src", [2]), ...on(r, "src", [3]).slice(0, 1)], end: "fin" });
});

test("media FETCH: blocks that leave the window while an answer is written don't change it", async () => {
  const held = new Set<bigint>();
  let open = () => {};
  const r = await mediaPub({ window: 1, at: (d, { c }) => {
    if (d.track !== "src" || d.object % 256 !== 0) return;
    // block 1's first source datagram: the answer starts, its first write held until block 4's
    if (d.block === 1) { open = hold(c, "write", held); held.add(c.standalone("src", [0, 0], [9, 0])); }
    if (d.block === 4) open();
  } });
  assert.deepEqual(await answer(r.c, [...held][0]), { ok: [0, 257], eot: 0, items: [...on(r, "src", [0]), ...on(r, "src", [1]).slice(0, 1)], end: "fin" });
});

test("media FETCH: a block that leaves the window while FETCH_OK is written stays in the answer, not under the marker", async () => {
  const ids: bigint[] = [];
  let open = () => {};
  const r = await mediaPub({ window: 1, at: (d, { c }) => {
    if (d.track !== "src" || d.object % 256 !== 0) return;
    // block 2's first source datagram: block 1 is held, block 0 has left; FETCH_OK is held until block 3's, when block 1 has left
    if (d.block === 2) { open = hold(c, "accept", true); ids.push(c.standalone("src", [0, 0], [9, 0])); }
    if (d.block === 3) open();
  } });
  const gone = lastOn(r, "src", 0);
  assert.deepEqual(await answer(r.c, ids[0]),
    { ok: [1, 1], eot: 0, items: [marker(gone.group, gone.object), ...on(r, "src", [1]), ...on(r, "src", [2]).slice(0, 1)], end: "fin" });
});

test("media FETCH: groupLast while the group's last block hasn't started is its newest started block's", async () => {
  // three blocks per group, a window of one block: block 0 has left before block 2, group 0's last, starts
  const samples72 = Array.from({ length: 72 }, (_, i) => ({ payload: new Uint8Array(900).fill(i), key: i % 36 === 0 }));
  const triple = new MediaBlocks({ codec: "av01.0.04M.08", width: 2, height: 2, fps: 60, samples: samples72 }, 12, 0.005, 36);
  const ids: bigint[] = [];
  const r = await mediaPub({ media: triple, window: 1, at: (d, { c }) => {
    // block 1's first repair datagram: its source is out, block 2 hasn't started
    if (d.track === "rep1" && d.block === 1 && ids.length === 0) ids.push(c.standalone("src", [0, 5], [9, 0], { order: 2n }));
  } });
  // group 0's last src object so far is block 1's 0.265, so Start 0.5 is a Location the track has: the marker stays there
  assert.deepEqual((await answer(r.c, ids[0])).items, [...on(r, "src", [1]), marker(0, 5)]);
});

test("media FETCH: a rung's repair sent after its block left the window: the marker at that block's scheduled last object, no gap", async () => {
  // every repair datagram to a subscriber takes 4 ms: the rungs fall behind the 5 ms blocks, so block 4's repair
  // goes out after block 5's source and is not kept
  const r = await mediaPub({ window: 1, setup: ({ c }) => {
    for (const t of ["rep1", "rep2", "rep3"]) c.subscribe(t);
    c.delay = () => 4;
  } });
  const rep3 = (b: number) => r.seen.filter((d) => d.track === "rep3" && d.block === b);
  const last4 = rep3(4).at(-1)!;
  assert.deepEqual([last4.group, last4.object], [2, 5]);
  assert.deepEqual((await answer(r.c, r.c.standalone("rep3", [0, 0], [9, 0]))).items, [marker(2, 5), ...rep3(5).map(item)]);
});

test("media FETCH mid-run: a rung before its first object is INVALID_RANGE; one without its newest block's repair yet stops at its Largest", async () => {
  const ids: Record<string, bigint> = {};
  const r = await mediaPub({ at: (d, { c }) => {
    if (d.track !== "src" || d.object % 256 !== 0) return;
    if (d.block === 0) ids.early = c.standalone("rep1", [0, 0], [9, 0]);
    // block 3's source is being sent; its repair is not encoded yet
    if (d.block === 3) ids.rep1 = c.standalone("rep1", [0, 0], [9, 0]);
  } });
  assert.deepEqual(await answer(r.c, ids.early), { error: RequestError18.INVALID_RANGE, bytes: 0 });
  const last2 = lastOn(r, "rep1", 2);
  assert.deepEqual(await answer(r.c, ids.rep1),
    { ok: [last2.group, last2.object + 1], eot: 0, items: on(r, "rep1", [0, 1, 2]), end: "fin" });
});

test("media FETCH: a Joining FETCH on src ends at the SUBSCRIBE_OK Largest with no gap; one naming a closed subscription is INVALID_JOINING_REQUEST_ID", async () => {
  // test_serve_fetch_joining_an_ended_subscription_is_invalid_joining_request_id
  const ids: Record<string, bigint> = {};
  const r = await mediaPub({ at: (d, { c }) => {
    // block 3's third source datagram, 1.258
    if (d.track === "src" && d.group === 1 && d.object === 258 && ids.sub === undefined) {
      // as the session releases a Joining FETCH that arrived while its subscription was pending
      c.onAccept = (id) => { ids.join ??= c.joining(id, 0); };
      ids.sub = c.subscribe("src");
    }
  } });
  const { c } = r;
  assert.deepEqual(c.accepted.get(ids.sub)!.largest, { group: 1n, object: 258n });
  assert.deepEqual(await answer(c, ids.join), { ok: [1, 259], eot: 0,
    items: [...on(r, "src", [2]), ...on(r, "src", [3]).slice(0, 3)], end: "fin" });
  c.onSubscribeClosed!(ids.sub);
  assert.deepEqual(await answer(c, c.joining(ids.sub, 0)), { error: RequestError18.INVALID_JOINING_REQUEST_ID, bytes: 0 });
});

test("media FETCH: a src datagram dropped before sending is served, and a block lost beyond repair decodes with what was fetched", async () => {
  // block 1's source is all dropped: 10 symbols lost against 6 of repair
  const r = await mediaPub({ drop: (d) => d.track === "src" && d.group === 0 && d.object >= 256,
    setup: ({ c }) => { for (const t of ["src", "rep1", "rep2", "rep3"]) c.subscribe(t); } });
  const { c } = r;
  const alias = new Map(["src", "rep1", "rep2", "rep3"].map((t, i) => [c.accepted.get(BigInt(i))!.alias, t]));
  const got = new BlockCollector(2);
  for (const d of c.datagrams) {
    const track = alias.get(d.alias)!;
    got.add(track, Number(d.group), Number(d.object),
      r.seen.find((s) => s.track === track && s.group === Number(d.group) && s.object === Number(d.object))!.payload);
  }
  assert.equal(got.decode(1).status, "lost");
  const a = await answer(c, c.standalone("src", [0, 256], [0, 512]));
  assert.deepEqual(a.items, on(r, "src", [1]));
  for (const it of a.items!) got.add("src", it.g, it.o, Uint8Array.from(it.payload!));
  const b1 = got.decode(1);
  assert.equal(b1.status, "intact");
  assert.equal(b1.status === "intact" && b1.objects.length, 12);
});

test("media FETCH with --coder swif: the rungs' answers carry codec 3 and recover source lost on the subscription", async () => {
  // block 1: 3 source symbols lost on src, no rung subscribed
  const r = await mediaPub({ coder: "swif", drop: (d) => d.track === "src" && d.group === 0 && d.object >= 256 && d.object < 259,
    setup: ({ c }) => { c.subscribe("src"); } });
  const { c } = r;
  const got = new BlockCollector(2, CODEC_SWIF);
  for (const d of c.datagrams) {
    got.add("src", Number(d.group), Number(d.object),
      r.seen.find((s) => s.track === "src" && s.group === Number(d.group) && s.object === Number(d.object))!.payload);
  }
  assert.equal(got.decode(1).status, "lost");
  for (const t of ["rep1", "rep2", "rep3"]) {
    const a = await answer(c, c.standalone(t, [0, 256], [0, 512]));
    assert.deepEqual(a.items, on(r, t, [1]), t);
    for (const it of a.items!) {
      const payload = Uint8Array.from(it.payload!);
      assert.equal(parseRepairObject(payload).codec, CODEC_SWIF, `${t} ${it.g}.${it.o}`);
      assert.equal(got.add(t, it.g, it.o, payload), "ok");
    }
  }
  assert.equal(got.codecMismatch, 0);
  const b1 = got.decode(1);
  assert.equal(b1.status, "recovered", b1.status === "lost" ? b1.reason : "");
  if (b1.status === "recovered") {
    b1.objects.forEach((o, i) => assert.equal(Buffer.compare(unpackLocObject(o).payload, media.payloads(1)[i]), 0, `frame ${i}`));
  }
});

test("media FETCH: End of Track is 0 while the last block's repair is queued, and after a stop() before or during the last block", async () => {
  // test_serve_fetch_catalog_never_ends_the_track_media_does
  const ids: bigint[] = [];
  const r = await mediaPub({ at: (d, { c }) => {
    // block 5's last repair datagram: src has sent its last object, the repair queue hasn't settled
    if (d.track === "rep3" && d.block === 5 && ids.length === 0) ids.push(c.standalone("src", [2, 0], [9, 0]));
  } });
  const last = lastOn(r, "src", 5);
  assert.deepEqual(await answer(r.c, ids[0]), { ok: [2, last.object + 1], eot: 0, items: on(r, "src", [4, 5]), end: "fin" });
  assert.equal((await answer(r.c, r.c.standalone("src", [2, 0], [9, 0]))).eot, 1);

  const s = await mediaPub({ at: (d, { pub }) => { if (d.track === "src" && d.block === 3 && d.object === 256) void pub.stop(); } });
  const a = await answer(s.c, s.c.standalone("src", [0, 0], [9, 0]));
  assert.deepEqual([a.ok, a.eot], [[1, 266], 0]);
  // stop() during the last block: all its source is out and every block was started, but its repair is cut
  const l = await mediaPub({ at: (d, { pub }) => { if (d.track === "src" && d.block === 5 && d.object === 256) void pub.stop(); } });
  const e = await answer(l.c, l.c.standalone("src", [0, 0], [9, 0]));
  assert.deepEqual([e.ok, e.eot], [[2, 266], 0]);
});

test("media FETCH: with serveFetch, video is still NOT_SUPPORTED and the catalog served", async () => {
  const r = await mediaPub({ plain: "video", setup: ({ c }) => { c.subscribe("catalog"); } });
  const { c, pub } = r;
  assert.deepEqual(await answer(c, c.standalone("video", [0, 0], [0, 1])), { error: RequestError18.NOT_SUPPORTED, bytes: 0 });
  assert.equal((await answer(c, c.standalone("catalog", [0, 0], [0, 1]))).end, "fin");
  assert.ok(r.lines.includes("FETCH 1 refused: FETCH served for catalog, src and the rungs only, not video"), r.lines.join("\n"));
  assert.deepEqual(pub.fetches, { served: 1, refused: 1, failed: 0, cancelled: 0 });
  assert.equal(pub.mediaFetches.refused, 0);
});

test("media FETCH: a failed write resets it, never FIN; the blocks go on", async () => {
  const ids: bigint[] = [];
  const r = await mediaPub({ setup: ({ c }) => { c.subscribe("src"); }, at: (d, { c }) => {
    if (d.track !== "src" || d.block !== 2 || ids.length) return;
    c.fetchWrite = () => { throw new Error("stream reset by peer"); };
    ids.push(c.standalone("src", [0, 0], [9, 0]));
  } });
  assert.deepEqual(await answer(r.c, ids[0]), { ok: [1, 1], eot: 0, items: [], end: "abort" });
  assert.deepEqual(sentTo(r.c, 0n), at("src", [0, 0]));
  assert.deepEqual(r.pub.mediaFetches, { served: 0, refused: 0, failed: 1, cancelled: 0, queued: 0, objects: 0, beyondWindow: 0 });
  assert.ok(r.lines.includes(`FETCH ${ids[0]} src standalone 0.0..9.0 failed, reset: stream reset by peer`), r.lines.join("\n"));
});

test("media FETCH queue: with 1 + rungs in flight the next gets FETCH_OK at once and waits; served from what the window holds when it starts", async () => {
  const held = new Set<bigint>();
  let open = () => {};
  const ids: bigint[] = [];
  const r = await mediaPub({ window: 2, at: (d, { c }) => {
    // block 2's first source datagram, 1.0
    if (d.track !== "src" || d.block !== 2 || d.object !== 0) return;
    open = hold(c, "write", held);
    // small enough for the memory rule: the in-flight limit is what holds the fifth back
    for (let i = 0; i < 4; i++) held.add(c.standalone("rep1", [0, 0], [9, 0]));
    ids.push(c.standalone("src", [0, 0], [9, 0]));
  } });
  const { c, pub } = r;
  const queued = c.fetches.get(ids[0])!;
  // FETCH_OK with the End Location of its arrival; no FETCH_HEADER yet
  assert.deepEqual([queued.ok!.endLocation, queued.events], [{ group: 1n, object: 1n }, ["ok"]]);
  for (const id of held) assert.deepEqual(c.fetches.get(id)!.events, ["ok", "header"]);
  assert.equal(pub.mediaFetches.queued, 1);
  open();
  // blocks 4 and 5 are held now, block 3 the newest that left: all it asked for has left, and nothing after 1.0 is sent
  assert.deepEqual(await answer(c, ids[0]), { ok: [1, 1], eot: 0, items: [marker(1, 0)], end: "fin" });
  assert.deepEqual(queued.events, ["ok", "header"]);
  for (const id of held) assert.deepEqual((await answer(c, id)).items, on(r, "rep1", [0, 1]));
});

test("media FETCH queue: full, EXCESSIVE_LOAD and no FETCH_OK; a FETCH the peer cancelled is pruned for a new one, or skipped at dequeue", async () => {
  const r = await mediaPub();
  const { c, pub } = r;
  const held = new Set<bigint>();
  const open = hold(c, "write", held);
  const f = () => c.standalone("rep1", [0, 0], [9, 0]);
  for (let i = 0; i < 4; i++) held.add(f());
  const [e, g, h, i] = [f(), f(), f(), f()];
  await settle();
  assert.deepEqual(await answer(c, f()), { error: RequestError18.EXCESSIVE_LOAD, bytes: 0 });
  for (const id of [e, g, h, i]) assert.deepEqual(c.fetches.get(id)!.events, ["ok"]);
  c.cancel(g);
  const j = f();
  await settle();
  assert.deepEqual(c.fetches.get(j)!.events, ["ok"]);
  c.cancel(h);
  open();
  for (const id of [...held, e, i, j]) assert.equal((await answer(c, id)).end, "fin");
  for (const id of [g, h]) assert.deepEqual(c.fetches.get(id)!.events, ["ok"]);
  assert.deepEqual(pub.mediaFetches, { served: 7, refused: 1, failed: 0, cancelled: 2, queued: 5, objects: 7 * 12, beyondWindow: 0 });
});

test("media FETCH queue: a queued FETCH the session holds as completed is dropped as a cancelled one, and the provider forgets it", async () => {
  const r = await mediaPub();
  const { c, pub } = r;
  const held = new Set<bigint>();
  const open = hold(c, "write", held);
  const f = () => c.standalone("rep1", [0, 0], [9, 0]);
  for (let i = 0; i < 4; i++) held.add(f());
  const [e, g, h, i] = [f(), f(), f(), f()];
  await settle();
  const last = lastOn(r, "rep1", 5);
  assert.deepEqual(c.fetchLargest!(g), { group: BigInt(last.group), object: BigInt(last.object) });
  // ended (FETCH_CANCEL) but still known to the session: pruned for a new FETCH with the queue full
  c.fetches.get(g)!.state = "completed";
  const j = f();
  await settle();
  assert.deepEqual(c.fetches.get(j)!.events, ["ok"]);
  assert.equal(c.fetchLargest!(g), null);
  // and skipped at dequeue
  c.fetches.get(h)!.state = "completed";
  open();
  for (const id of [...held, e, i, j]) assert.equal((await answer(c, id)).end, "fin");
  assert.deepEqual([c.fetches.get(g)!.events, c.fetches.get(h)!.events], [["ok"], ["ok"]]);
  assert.equal(c.fetchLargest!(h), null);
  assert.deepEqual([pub.mediaFetches.cancelled, pub.mediaFetches.served], [2, 7]);
});

test("media FETCH queue: a queued FETCH cancelled while its FETCH_OK is written, whose FETCH_OK then fails, counts as cancelled once", async () => {
  const r = await mediaPub();
  const { c, pub } = r;
  const writes = gate(), accept = gate();
  let acceptHeld = false;
  c.fetchStep = (s) => s === "write" ? writes.wait
    : s === "accept" && acceptHeld ? accept.wait.then(() => { throw new Error("no FETCH to accept"); }) : undefined;
  const held = [0, 1, 2, 3].map(() => c.standalone("rep1", [0, 0], [9, 0]));
  acceptHeld = true;
  const queued = c.standalone("rep1", [0, 0], [9, 0]);
  await settle();
  c.cancel(queued);
  // the four finish, and the dequeue drops the cancelled one before its FETCH_OK is out
  writes.open();
  for (const id of held) assert.equal((await answer(c, id)).end, "fin");
  accept.open();
  for (let n = 0; n < 5; n++) await settle();
  assert.deepEqual([pub.mediaFetches.cancelled, pub.mediaFetches.failed, pub.mediaFetches.queued], [1, 0, 1]);
});

test("media FETCH memory: answers in flight hold at most the window plus its largest block; a normal recovery starts at once", async () => {
  /** With src, rep1 and rep2 whole in flight, a src FETCH of its first n objects: whether it started at once, and its items. */
  const run = async (r: MediaRun, n: number) => {
    const { c } = r;
    const src = r.seen.filter((d) => d.track === "src");
    const held = new Set<bigint>();
    const open = hold(c, "write", held);
    for (const t of ["src", "rep1", "rep2"]) held.add(c.standalone(t, [0, 0], [9, 0]));
    const id = c.standalone("src", [0, 0], [src[n - 1].group, src[n - 1].object + 1]);
    await settle();
    const started = c.fetches.get(id)!.events.includes("header");
    open();
    for (const x of held) assert.equal((await answer(c, x)).end, "fin");
    return { started, items: (await answer(c, id)).items };
  };
  // every datagram carries the same payload size, so bytes go in objects: the window is 6 blocks of 16, the largest
  // block 16, and 60 + 12 + 12 are in flight. n = 7 * 16 - 84 brings the total to exactly the limit, and starts
  const r = await mediaPub();
  assert.deepEqual(await run(r, 7 * 16 - 84), { started: true, items: on(r, "src").slice(0, 7 * 16 - 84) });
  // one object more waits, and starts once one of them finishes
  assert.deepEqual(await run(r, 7 * 16 - 84 + 1), { started: false, items: on(r, "src").slice(0, 7 * 16 - 84 + 1) });
  assert.equal(r.pub.mediaFetches.queued, 1);

  // blocks of unequal sizes: block 2's frames are three times as large, so the largest block held is neither the
  // oldest nor the newest, and it is the one the limit adds
  const big = new MediaBlocks({ codec: "av01.0.04M.08", width: 2, height: 2, fps: 60,
    samples: samples.map((x, i) => (i >= 24 && i < 36 ? { ...x, payload: new Uint8Array(2700).fill(i) } : x)) }, 12, 0.005, 24);
  const u = await mediaPub({ media: big });
  const perBlock = [0, 1, 2, 3, 4, 5].map((b) => u.seen.filter((d) => d.block === b).length);
  assert.ok(perBlock[2] > Math.max(perBlock[0], perBlock[1], perBlock[5]), perBlock.join(" "));
  const n = perBlock.reduce((x, y) => x + y, 0) + perBlock[2] - u.seen.filter((d) => d.track !== "rep3").length;
  assert.equal((await run(u, n)).started, true);
  assert.equal((await run(u, n + 1)).started, false);

  // during live sending, src and each rung once, from the start: all four start at once
  const held = new Set<bigint>();
  let started: string[][] = [];
  const s = await mediaPub({ window: 2, at: (d, { c }) => {
    if (d.track !== "src" || d.block !== 4 || d.object !== 0) return;
    const open = hold(c, "write", held);
    for (const t of ["src", "rep1", "rep2", "rep3"]) held.add(c.standalone(t, [0, 0], [9, 0]));
    setImmediate(() => { started = [...held].map((id) => c.fetches.get(id)!.events); open(); });
  } });
  assert.deepEqual(started, Array(4).fill(["ok", "header"]));
  for (const id of held) assert.equal((await answer(s.c, id)).end, "fin");
  assert.equal(s.pub.mediaFetches.queued, 0);
});

test("media FETCH: FETCH_OK before a queued answer's FETCH_HEADER; the fetch Largest Location provider gives its track's current Largest", async () => {
  const held = new Set<bigint>();
  const seen: Record<string, Location | null> = {};
  let release = () => {};
  const r = await mediaPub({ at: (d, { c }) => {
    if (d.track !== "src" || d.object % 256 !== 0) return;
    if (d.block === 2) {
      release = hold(c, "write", held);
      held.add(c.standalone("src", [0, 0], [9, 0]));
      held.add(c.standalone("rep2", [0, 0], [9, 0]));
    }
    if (d.block === 4) {
      const [s, r2] = [...held];
      seen.src = c.fetchLargest!(s);
      seen.rep2 = c.fetchLargest!(r2);
      seen.other = c.fetchLargest!(99n);
    }
  } });
  const last2 = lastOn(r, "rep2", 3);
  assert.deepEqual(seen, { src: { group: 2n, object: 0n }, rep2: { group: 1n, object: BigInt(last2.object) }, other: null });
  release();
  const { c } = r;
  for (const id of held) await answer(c, id);
  const four = new Set<bigint>();
  const open = hold(c, "open", four);
  for (let i = 0; i < 4; i++) four.add(c.standalone("rep1", [0, 0], [9, 0]));
  const queued = c.standalone("rep1", [0, 0], [9, 0]);
  await settle();
  assert.deepEqual(c.fetches.get(queued)!.events, ["ok"]);
  open();
  await answer(c, queued);
  assert.deepEqual(c.fetches.get(queued)!.events, ["ok", "header"]);
});

test("media FETCH with --rungs '': only src, one in flight and one queued", async () => {
  const r = await mediaPub({ rungs: [] });
  const { c } = r;
  const held = new Set<bigint>();
  const open = hold(c, "write", held);
  held.add(c.standalone("src", [0, 0], [9, 0]));
  const queued = c.standalone("src", [0, 0], [0, 1]);
  await settle();
  assert.deepEqual(c.fetches.get(queued)!.events, ["ok"]);
  assert.deepEqual(await answer(c, c.standalone("src", [0, 0], [0, 1])), { error: RequestError18.EXCESSIVE_LOAD, bytes: 0 });
  assert.deepEqual(await answer(c, c.standalone("rep1", [0, 0], [0, 1])), { error: RequestError18.DOES_NOT_EXIST, bytes: 0 });
  open();
  assert.equal((await answer(c, queued)).end, "fin");
});

/** Mock setTimeout and Date from now on; tick(ms) advances them, letting the answers run between steps. */
async function mockClock<T>(f: (tick: (ms: number) => Promise<void>) => Promise<T>): Promise<T> {
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  const tick = async (ms: number) => {
    for (let t = 0; t < ms; t += 100) {
      for (let i = 0; i < 5; i++) await flush();
      mock.timers.tick(Math.min(100, ms - t));
    }
    for (let i = 0; i < 5; i++) await flush();
  };
  try { return await f(tick); } finally { mock.timers.reset(); }
}

test(`media FETCH stall: an acceptFetch, openFetchStream, write or closeFetchStream held ${FETCH_STALL_S} s is reset`, async () => {
  const r = await mediaPub();
  const { c, pub } = r;
  for (const [n, step] of (["accept", "open", "write", "close"] as const).entries()) {
    await mockClock(async (tick) => {
      hold(c, step, true);
      const id = c.standalone("rep1", [0, 0], [9, 0]);
      await tick(FETCH_STALL_S * 1000 - 100);
      assert.equal(c.fetches.get(id)!.end, undefined, step);
      await tick(100);
      assert.equal(c.fetches.get(id)!.end, "abort", step);
      assert.equal(pub.mediaFetches.failed, n + 1);
      assert.ok(r.lines.includes(`FETCH ${id} rep1 standalone 0.0..9.0 failed, reset: no progress in ${FETCH_STALL_S} s`), r.lines.join("\n"));
    });
  }
});

test("media FETCH pacing: by default 0.15 x the live payload rate of src and every rung over one loop; --fetch-kbps overrides it", async () => {
  // one loop of the clip, 4 blocks: every datagram sent, over the loop's duration. By hand, each block is 10
  // source symbols and 3 rungs of 2 repair symbols, 1126 B each, every 5 ms.
  const r = await mediaPub({ blocks: media.blocks.length, fetchKbps: undefined });
  assert.equal(media.blocks.length, 4);
  assert.deepEqual(["src", "rep1", "rep2", "rep3"].map((t) => r.seen.filter((d) => d.track === t).length), [40, 8, 8, 8]);
  const live = r.seen.reduce((n, d) => n + d.payload.length, 0) * 8 / (4 * media.gapS) / 1000;
  assert.ok(Math.abs(live - 16 * 1126 * 8 / 0.005 / 1000) < 1e-6, String(live));
  assert.ok(Math.abs(r.pub.fetchKbps - 0.15 * live) < 1e-6, `${r.pub.fetchKbps} kbit/s, live ${live}`);
  assert.ok(r.lines.some((l) => l.endsWith("; paced to 4324 kbit/s, 0.15 × the 28826 kbit/s live payload rate of src and the rungs, "
    + "all answers together")), r.lines.join("\n"));

  // blocks of unequal sizes (block 2's frames three times as large): every block of the loop counts, not block 0's alone
  const big = new MediaBlocks({ codec: "av01.0.04M.08", width: 2, height: 2, fps: 60,
    samples: samples.map((x, i) => (i >= 24 && i < 36 ? { ...x, payload: new Uint8Array(2700).fill(i) } : x)) }, 12, 0.005, 24);
  const u = await mediaPub({ media: big, blocks: 4, fetchKbps: undefined });
  const uLive = u.seen.reduce((n, d) => n + d.payload.length, 0) * 8 / (4 * big.gapS) / 1000;
  assert.ok(uLive > live * 1.1, `${uLive} ${live}`);
  assert.ok(Math.abs(u.pub.fetchKbps - 0.15 * uLive) < 1e-6, `${u.pub.fetchKbps} kbit/s, live ${uLive}`);

  const share = await mediaPub({ blocks: 1, fetchKbps: undefined, fetchShare: 0.3 });
  assert.ok(Math.abs(share.pub.fetchKbps - 0.3 * live) < 1e-6, String(share.pub.fetchKbps));
  for (const fetchShare of [undefined, 0.3]) {
    const set = await mediaPub({ blocks: 1, fetchKbps: 250, fetchShare });
    assert.equal(set.pub.fetchKbps, 250);
    assert.ok(set.lines.some((l) => l.endsWith("; paced to 250 kbit/s, set by --fetch-kbps, all answers together")), set.lines.join("\n"));
  }
});

test("media FETCH stall: waiting longer than that for the pacer between objects, or in the queue, is not a stall", async () => {
  // a payload of 1126 B every 11 s
  const r = await mediaPub({ fetchKbps: 1126 * 8 / 11000 });
  const { c, pub } = r;
  await mockClock(async (tick) => {
    // two objects 11 s apart; then four answers of two objects each in flight and a fifth queued behind them
    const paced = c.standalone("rep1", [0, 0], [0, 2]);
    await tick(15_000);
    assert.equal(c.fetches.get(paced)!.end, "fin");
    const ids = [0, 1, 2, 3, 4].map(() => c.standalone("rep1", [0, 0], [0, 2]));
    await flush();
    assert.deepEqual(c.fetches.get(ids[4])!.events, ["ok"]);
    await tick(150_000);
    for (const id of ids) assert.equal(c.fetches.get(id)!.end, "fin");
  });
  assert.deepEqual([pub.mediaFetches.failed, pub.mediaFetches.served, pub.mediaFetches.queued], [0, 6, 1]);
});

test("media FETCH pacing: every answer in flight shares one budget, bytes written by t at most rate x t plus one object", async () => {
  const kbps = 8;   // 1 B a ms
  const r = await mediaPub({ fetchKbps: kbps });
  const { c } = r;
  const ids = await mockClock(async (tick) => {
    const ids = ["rep1", "rep2"].map((t) => c.standalone(t, [0, 0], [9, 0]));
    await tick(30_000);
    return ids;
  });
  const writes = ids.flatMap((id) => { assert.equal(c.fetches.get(id)!.end, "fin"); return c.fetches.get(id)!.writes; })
    .sort((a, b) => a.at - b.at);
  assert.equal(writes.length, 24);
  const t0 = writes[0].at;
  let bytes = 0;
  for (const w of writes) {
    bytes += w.bytes;
    assert.ok(bytes <= kbps / 8 * (w.at - t0) + 1126, `${bytes} B by ${w.at - t0} ms`);
  }
  assert.ok(writes.at(-1)!.at - t0 >= 23 * 1126 - 1);
});
