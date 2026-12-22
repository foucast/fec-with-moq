// The FEC publisher's MoQ side: announces the namespace, answers SUBSCRIBE for `catalog`, `src` and
// the repair rungs, sends the catalog as a new group every interval on its own subgroup stream, and
// each block's datagrams at the block rate, the source before the repair is encoded and each rung's
// repair as a task of its own, so the next block's source keeps its slot. Each
// subscription gets what its filter asks for, from the Largest Object its SUBSCRIBE_OK reports; a
// late subscription to `src` or a rung starts at a block start, the same block on every one. The
// plain track (`video`, for players without FEC) carries the same frames as LOC objects, a subgroup
// stream per group (GOP). A FETCH for `catalog`, standalone or joining (§10.12), is answered with the
// catalog object of each group asked for, from the last CATALOG_FETCH_GROUPS groups, and older ones
// as an unknown range. With serveFetch, a FETCH for `src` or a rung is answered from a window of the
// datagrams sent (FetchHistory): FETCH_OK on arrival, then the response stream once admitted, every
// answer paced on one shared budget. A FETCH for any other track is refused.

import { FetchState, MAX_VI64, MessageParam, PublishDoneCode18, RequestError18, SubgroupIdMode, vi64EncodingLength,
  type Fetch, type SubscriptionWindow } from "@openmoq/transport";
import type { MoqtConnection } from "@openmoq/webtransport";
import { FEC_CODERS, type CoderName } from "fec-decoder/src/catalog.ts";
import { coderFor } from "fec-decoder/src/coder.ts";
import { layoutBlock } from "fec-decoder/src/layout.ts";
import { repairTrackName, rungSlices } from "fec-decoder/src/schedule.ts";
import { connect } from "./connect.ts";
import { CATALOG_FETCH_GROUPS, catalogFetch, rangeFetch, type FetchItem } from "./fetch.ts";
import { FetchHistory, fetchWindowBlocks, type Snapshot } from "./history.ts";
import { admits, describeFilter, filterWindow, Largest, requestedFilter, subscribeOkParams, type Location } from "./filter.ts";
import type { MediaBlocks } from "./media.ts";
import { plainObjects, type PlainObject } from "./plain.ts";
import { blockDatagrams, maxPayload, SOURCE_TRACK, type Datagram } from "./producer.ts";

export const CATALOG_TRACK = "catalog";

function until(t: number): Promise<void> | void {
  const ms = t - performance.now();
  if (ms > 0) return new Promise((r) => setTimeout(r, ms));
}

/** A draft-18 OBJECT_DATAGRAM header at its largest: type, alias, group, object (vi64 each), priority. */
export const MAX_DATAGRAM_HEADER = 1 + 3 * vi64EncodingLength(MAX_VI64) + 1;

/** Send failures are logged at the first one, then at most once per this many ms per track. */
const FAIL_LOG_MS = 5000;

/** How long stop() waits for the block loop, the repair and the plain track's queue (default). */
export const STOP_WAIT_MS = 2000;

/** A block whose source starts more than this many ms after its slot is logged as LATE (default). */
export const LATE_MS = 50;

export { CATALOG_FETCH_GROUPS };

/** The catalog objects' Publisher Priority in a FETCH response: the Default Publisher Priority (§12.4). */
const CATALOG_PRIORITY = 128;

/** A media FETCH object's Publisher Priority: the live datagrams'. */
const MEDIA_PRIORITY = 128;

/** A media FETCH whose acceptFetch, openFetchStream, write or closeFetchStream takes longer than this is reset. */
export const FETCH_STALL_S = 10;

/** The media FETCH window, in seconds of blocks (default). */
export const FETCH_WINDOW_S = 30;

/**
 * Every media FETCH answer together is paced to this share of the live payload rate of `src` and the rungs
 * (default; README, "Where 0.15 comes from").
 */
export const FETCH_SHARE = 0.15;

/** A block's payload on `src` and every rung, in bytes: its k source symbols and the rungs' repair, one datagram each. */
function blockPayloadBytes(media: MediaBlocks, rungs: number[], b: number): number {
  const k = layoutBlock(media.objects(b, 0).map((o) => o.length)).k;
  return (k + (rungs.length ? rungSlices(k, rungs).at(-1)!.stop : 0)) * maxPayload(media.n);
}

/** The payload bit rate of `src` and every rung, in kbit/s: every block of one loop of the clip, over the loop's duration. */
export function livePayloadKbps(media: MediaBlocks, rungs: number[]): number {
  let bytes = 0;
  for (let b = 0; b < media.blocks.length; b++) bytes += blockPayloadBytes(media, rungs, b);
  return bytes * 8 / (media.blocks.length * media.gapS) / 1000;
}

/** Rejects if `p` hasn't settled within FETCH_STALL_S. */
function unstalled<T>(p: Promise<T>): Promise<T> {
  let t: NodeJS.Timeout | undefined;
  const stall = new Promise<never>((_, reject) => {
    t = setTimeout(() => reject(new Error(`no progress in ${FETCH_STALL_S} s`)), FETCH_STALL_S * 1000);
  });
  return Promise.race([p, stall]).finally(() => clearTimeout(t));
}

/** One budget for every media FETCH answer together: each object waits for its turn at the rate (to the ms). */
class Pacer {
  private next = 0;
  private readonly bytesPerMs: number;
  private readonly now: () => number;

  constructor(kbps: number, now: () => number) {
    this.bytesPerMs = kbps / 8;
    this.now = now;
  }

  wait(bytes: number): Promise<void> | void {
    const now = this.now(), at = Math.max(now, this.next);
    this.next = at + bytes / this.bytesPerMs;
    if (at - now >= 1) return new Promise((r) => setTimeout(r, at - now));
  }
}

export interface PublisherOptions {
  url: string;
  certHash?: string;
  namespace: string;
  media: MediaBlocks;
  catalog: Uint8Array;
  rungs: number[];
  /** The FEC code of the source and repair datagrams, as the catalog names it (default isal). */
  coder?: CoderName;
  /** The plain track's name (the catalog's `video`); none when absent. */
  plain?: string;
  catalogIntervalS?: number;
  /** Return true to drop a datagram before it is sent (simulated loss on the publisher). */
  drop?: (d: Datagram) => boolean;
  /** Spread a block's source datagrams evenly over this fraction of the block period (0: back to back). */
  paceSource?: number;
  /** Spread each rung's repair for a block evenly over this fraction of the block period, after the source. */
  paceRepair?: number;
  /** Stop after this many blocks (default: run until stop()). */
  blocks?: number;
  /** Log LATE when a block's source starts more than this many ms after its slot (default LATE_MS). */
  lateMs?: number;
  /** stop() waits at most this long for what is being sent, then resets the plain streams (default STOP_WAIT_MS). */
  stopWaitMs?: number;
  /** Answer FETCH for `src` and the rungs (default off: NOT_SUPPORTED, and no history kept). */
  serveFetch?: boolean;
  /** The window a media FETCH is answered from, in seconds of blocks (default FETCH_WINDOW_S). */
  fetchWindowS?: number;
  /** The pace of every media FETCH answer together, in kbit/s; overrides fetchShare. */
  fetchKbps?: number;
  /** The pace of every media FETCH answer together, as a share of livePayloadKbps (default FETCH_SHARE). */
  fetchShare?: number;
  /** The FETCH pacer's clock, in ms (default performance.now; a test hands in one it can mock). */
  clock?: () => number;
  log?: (line: string) => void;
  /** The session ended without stop(), or the block loop threw: the publisher can't go on. */
  onFatal?: (why: string) => void;
}

interface Sub {
  requestId: bigint; alias: bigint; ready: boolean; window: SubscriptionWindow;
  /** The filter names a start Location (AbsoluteStart / AbsoluteRange): the plain track may open a group there. */
  absolute: boolean;
  /** A datagram track's first block: the next one whose source hadn't started when it became ready. */
  fromBlock: number;
}

export interface TrackCounters { sent: number; dropped: number; failed: number }

/** A media FETCH from its arrival on: the range it serves, End being FETCH_OK's End Location. */
interface MediaFetch {
  id: bigint; track: string; what: string; start: Location; end: Location; descending: boolean;
  /** FETCH_OK is out: it may start serving. */
  accepted: boolean;
}

interface FailLog { at: number; since: number }

export class FecPublisher {
  readonly counters = new Map<string, TrackCounters>();
  private conn!: MoqtConnection;
  private closeConn: () => Promise<void> = async () => {};
  private datagramStats: () => Promise<{ expiredOutgoing: number; lostOutgoing: number } | null> = async () => null;
  private readonly subs = new Map<string, Sub[]>();
  private readonly largest = new Map<string, Largest>();
  /** Each plain subscription's open subgroup stream. */
  private readonly plainStreams = new Map<Sub, { group: number; stream: bigint }>();
  private plainQueue: Promise<void> = Promise.resolve();
  /** The datagram writes, one at a time: the session's datagram stream takes one writer at a time. */
  private datagramWrites: Promise<void> = Promise.resolve();
  /** Each rung's repair, one block after the other (paced); one queue for all rungs when unpaced. */
  private readonly repairQueues = new Map<string, Promise<void>>();
  /** Blocks started, those whose source started late, and the latest start after a slot (ms). */
  readonly blocksStarted = { all: 0, late: 0, maxLateMs: 0 };
  /** FETCHes answered, refused with REQUEST_ERROR, reset after a failed write, and cancelled by the peer mid-response. */
  readonly fetches = { served: 0, refused: 0, failed: 0, cancelled: 0 };
  /**
   * Media FETCHes: answered, refused, reset, cancelled by the peer, that waited for admission, objects
   * sent, and answers that reported an unknown range.
   */
  readonly mediaFetches = { served: 0, refused: 0, failed: 0, cancelled: 0, queued: 0, objects: 0, beyondWindow: 0 };
  /** What a media FETCH is answered from; none without serveFetch. */
  private readonly history?: FetchHistory;
  /** Media FETCHes waiting for admission, in arrival order. */
  private readonly fetchQueue: MediaFetch[] = [];
  /** Each media FETCH being served, and its snapshot's payload bytes. */
  private readonly serving = new Map<bigint, number>();
  /** Each media FETCH's track, from arrival to its end. */
  private readonly fetchTracks = new Map<bigint, string>();
  /** Media FETCHes served at once, and queued at most. */
  private readonly fetchLimit: number;
  private readonly pacer: Pacer;
  /** The pace of every media FETCH answer together, in kbit/s: fetchKbps, or fetchShare of livePayloadKbps. */
  readonly fetchKbps: number;
  /** The block loop sent all `blocks` blocks and every repair queue has settled: the tracks have ended. */
  private ended = false;
  private readonly failLog = new Map<string, FailLog>();
  private nextAlias = 1n;
  /** The last block whose source has started. */
  private sourceBlock = -1;
  private catalogGroup = 0n;
  private timers: NodeJS.Timeout[] = [];
  private stopped = false;
  /** stop() is done waiting: the plain track sends nothing more. */
  private plainCut = false;
  private readonly log: (line: string) => void;
  private readonly tracks: string[];
  private readonly o: PublisherOptions;
  done: Promise<void> = Promise.resolve();

  constructor(o: PublisherOptions) {
    if (o.coder !== undefined && !Object.hasOwn(FEC_CODERS, o.coder)) throw new RangeError(`unknown coder ${o.coder}`);
    this.o = o;
    this.log = o.log ?? ((l) => console.log(l));
    this.tracks = [CATALOG_TRACK, ...(o.plain ? [o.plain] : []), SOURCE_TRACK, ...o.rungs.map((_, r) => repairTrackName(r + 1))];
    for (const t of this.tracks) {
      this.subs.set(t, []);
      this.largest.set(t, new Largest());
      this.counters.set(t, { sent: 0, dropped: 0, failed: 0 });
    }
    if (o.serveFetch) {
      this.history = new FetchHistory(fetchWindowBlocks(o.fetchWindowS ?? FETCH_WINDOW_S, o.media.gapS), o.rungs,
        o.media.blocksPerGroup);
    }
    this.fetchLimit = 1 + o.rungs.length;
    this.fetchKbps = o.fetchKbps ?? (o.fetchShare ?? FETCH_SHARE) * livePayloadKbps(o.media, o.rungs);
    this.pacer = new Pacer(this.fetchKbps, o.clock ?? (() => performance.now()));
  }

  async start(): Promise<void> {
    const c = await connect(this.o.url, this.o.certHash, (conn) => this.attach(conn));
    this.closeConn = c.close;
    this.datagramStats = c.datagramStats;
    const worst = maxPayload(this.o.media.n) + MAX_DATAGRAM_HEADER;
    this.log(`CONNECTED ${this.o.url} draft 18; maxDatagramSize ${c.maxDatagramSize || "unknown"}, `
      + `largest datagram ${worst} B`);
    if (c.maxDatagramSize && worst > c.maxDatagramSize) {
      await c.close();
      throw new RangeError(`a ${this.o.media.n}-object block's datagram can reach ${worst} B, over the session's `
        + `maxDatagramSize ${c.maxDatagramSize} B; use fewer --objects`);
    }
    await this.serve();
  }

  /** Take the connection's callbacks (before SETUP). start() does it; a test can hand in its own connection. */
  attach(conn: MoqtConnection): void {
    this.conn = conn;
    conn.onSubscribe = (id, _ns, name, params) => void this.onSubscribe(id, new TextDecoder().decode(name), params);
    conn.onSubscribeClosed = (id) => this.onSubscribeClosed(id);
    conn.onFetch = (id, f) => void this.onFetch(id, f);
    conn.setFetchLargestLocationProvider((id) => {
      const track = this.fetchTracks.get(id);
      return track ? this.largest.get(track)!.value ?? null : null;
    });
    conn.onError = (e) => { if (!this.stopped) this.log(`connection error: ${e.message}`); };
    conn.onClose = (code, reason) => { if (!this.stopped) this.fatal(`SESSION-DEAD connection closed: ${code} ${reason ?? ""}`); };
  }

  /** Announce the namespace and start the catalog timer and the block loop. */
  async serve(): Promise<void> {
    await this.conn.publishNamespace([new TextEncoder().encode(this.o.namespace)]);
    this.log(`ANNOUNCED ${this.o.namespace}`);
    if (this.history) this.logFetchWindow();
    this.timers.push(setInterval(() => void this.sendCatalog(), (this.o.catalogIntervalS ?? 2) * 1000));
    this.done = this.runBlocks();
    this.done.catch((e: unknown) => this.fatal(`block loop: ${(e as Error).stack ?? e}`));
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    for (const t of this.timers) clearInterval(t);
    // Bounded: a write that never completes (a stream with no flow-control credit) mustn't hold stop().
    const limit = new Promise<void>((r) => { const t = setTimeout(r, this.o.stopWaitMs ?? STOP_WAIT_MS); t.unref(); });
    const settled = Promise.all([this.done.catch(() => {}), this.plainQueue.catch(() => {})]).then(() => true);
    if (!await Promise.race([settled, limit.then(() => false)])) this.log("STOP sending still pending; resetting the plain streams");
    this.plainCut = true;
    // A plain stream cut mid-group must not end with FIN: its header says it holds the group's end.
    await Promise.all([...this.plainStreams.values()].map((p) => this.conn.resetSubgroup(p.stream).catch(() => {})));
    this.plainStreams.clear();
    const ends = [...this.subs.values()].flat().filter((s) => s.ready)
      .map((s) => this.conn.publishDone(s.requestId, PublishDoneCode18.TRACK_ENDED, "publisher stopped").catch(() => {}));
    await Promise.race([Promise.all(ends), new Promise((r) => setTimeout(r, 1000))]);
    await this.closeConn();
  }

  private fatal(why: string): void {
    this.log(why);
    if (this.o.onFatal) this.o.onFatal(why);
  }

  private async onSubscribe(requestId: bigint, name: string, params?: Map<bigint, unknown[]>): Promise<void> {
    const list = this.subs.get(name);
    if (!list) {
      await this.conn.rejectSubscribe(requestId, RequestError18.DOES_NOT_EXIST, `no track ${name}`)
        .catch((e) => this.log(`rejectSubscribe ${name}: ${(e as Error).message}`));
      this.log(`SUBSCRIBE ${name} (${requestId}) refused`);
      return;
    }
    let filter;
    try {
      filter = requestedFilter(params);
    } catch (e) {
      await this.conn.rejectSubscribe(requestId, RequestError18.INVALID_RANGE, `bad filter: ${(e as Error).message}`)
        .catch(() => {});
      this.log(`SUBSCRIBE ${name} (${requestId}) refused: ${(e as Error).message}`);
      return;
    }
    // The window is fixed by the Largest Object reported now. Registered before SUBSCRIBE_OK goes
    // out, so an UNSUBSCRIBE in the meantime finds it; objects go to it only once it is ready, so
    // any sent while SUBSCRIBE_OK is being written are not sent to it.
    const largest = this.largest.get(name)!.value;
    const s: Sub = { requestId, alias: this.nextAlias++, ready: false, window: filterWindow(filter, largest),
      absolute: filter?.type === "AbsoluteStart" || filter?.type === "AbsoluteRange", fromBlock: 0 };
    list.push(s);
    try {
      await this.conn.acceptSubscribe(requestId, s.alias, { parameters: subscribeOkParams(largest) });
    } catch (e) {
      this.forget(list, s);
      this.log(`SUBSCRIBE ${name} (${requestId}) failed: ${(e as Error).message}`);
      return;
    }
    if (!list.includes(s)) { this.log(`SUBSCRIBE ${name} (${requestId}) closed before SUBSCRIBE_OK went out`); return; }
    // A datagram track's window would open just after its Largest Object, mid-block. Unless the filter
    // names a start Location, it opens at the next block whose source hasn't started, on `src` and on
    // every rung alike: a subscriber gets each block's source and repair whole from its first block.
    const datagrams = name !== CATALOG_TRACK && name !== this.o.plain;
    if (datagrams && !s.absolute) s.fromBlock = this.sourceBlock + 1;
    s.ready = true;
    this.log(`SUBSCRIBED ${name} request ${requestId} alias ${s.alias} filter ${describeFilter(filter)} `
      + `largest ${largest ? `${largest.group}.${largest.object}` : "none"} from ${s.window.start.group}.${s.window.start.object}`
      + (datagrams && !s.absolute ? ` block ${s.fromBlock}` : ""));
    if (name === CATALOG_TRACK) await this.sendCatalogTo(s, this.nextCatalogGroup());
  }

  private forget(list: Sub[], s: Sub): void {
    const i = list.indexOf(s);
    if (i >= 0) list.splice(i, 1);
  }

  private onSubscribeClosed(requestId: bigint): void {
    for (const [name, list] of this.subs) {
      const s = list.find((x) => x.requestId === requestId);
      if (s) { this.forget(list, s); this.plainStreams.delete(s); this.log(`UNSUBSCRIBED ${name} request ${requestId}`); }
    }
  }

  /**
   * A FETCH (§10.12): `catalog`'s, standalone or joining, is served, and with serveFetch `src`'s and
   * the rungs'; another track of ours is refused with NOT_SUPPORTED, a name we don't publish with
   * DOES_NOT_EXIST, and a Joining FETCH whose subscription has closed with INVALID_JOINING_REQUEST_ID.
   */
  private async onFetch(id: bigint, f: Fetch): Promise<void> {
    const q = f.fetch;
    let track: string | undefined;
    if (q.fetchType === 0x1) {
      const name = new TextDecoder().decode(q.trackName);
      const ours = q.trackNamespace.length === 1 && new TextDecoder().decode(q.trackNamespace[0]) === this.o.namespace;
      if (!ours) return this.refuseFetch(id, RequestError18.DOES_NOT_EXIST, `not namespace ${this.o.namespace}`);
      if (!this.subs.has(name)) return this.refuseFetch(id, RequestError18.DOES_NOT_EXIST, `no track ${name}`);
      track = name;
    } else {
      track = [...this.subs].find(([, list]) => list.some((s) => s.requestId === q.joiningRequestId))?.[0];
      if (!track) {
        return this.refuseFetch(id, RequestError18.INVALID_JOINING_REQUEST_ID, `no subscription ${q.joiningRequestId}`);
      }
    }
    const media = track !== CATALOG_TRACK && track !== this.o.plain && this.history !== undefined;
    if (track !== CATALOG_TRACK && !media) {
      return this.refuseFetch(id, RequestError18.NOT_SUPPORTED,
        this.history ? `FETCH served for catalog, src and the rungs only, not ${track}` : `FETCH served for catalog only, not ${track}`);
    }
    const counters = media ? this.mediaFetches : this.fetches;
    let range: { startLocation: Location; endLocation: Location };
    try {
      range = q.fetchType === 0x1 ? q : this.conn.resolveJoiningFetch(id);
    } catch (e) {
      return this.refuseFetch(id, RequestError18.INVALID_RANGE, (e as Error).message, counters);
    }
    // §10.2.8: GROUP_ORDER 0x2 is Descending; any other value, or none, Ascending.
    const descending = f.parameters.get(MessageParam.GROUP_ORDER)?.[0] === 2n;
    const { group: sg, object: so } = range.startLocation, { group: eg, object: eo } = range.endLocation;
    const what = `${q.fetchType === 0x1 ? "standalone" : "joining"} ${sg}.${so}..${eg}.${eo}`;
    if (media) return this.onMediaFetch(id, track, range.startLocation, range.endLocation, descending, what);
    const a = catalogFetch(range.startLocation, range.endLocation, this.largest.get(CATALOG_TRACK)!.value?.group,
      CATALOG_FETCH_GROUPS, descending);
    if ("invalid" in a) return this.refuseFetch(id, RequestError18.INVALID_RANGE, a.invalid);
    await this.serveCatalogFetch(id, what, a);
  }

  private async refuseFetch(id: bigint, code: bigint, why: string, counters: { refused: number } = this.fetches): Promise<void> {
    counters.refused++;
    this.log(`FETCH ${id} refused: ${why}`);
    await this.conn.rejectFetch(id, code, why).catch((e) => this.log(`rejectFetch ${id}: ${(e as Error).message}`));
  }

  /**
   * A media FETCH gets FETCH_OK on arrival, End Location and End of Track fixed from the track as it
   * is then (§10.13). It starts at once if nothing is queued and admit's rules allow; otherwise it
   * waits in a queue of at most fetchLimit. If the queue is still full after the FETCHes the peer
   * cancelled are dropped from it, it is refused with EXCESSIVE_LOAD.
   */
  private async onMediaFetch(id: bigint, track: string, start: Location, end: Location, descending: boolean,
    what: string): Promise<void> {
    const h = this.history!;
    const largest = this.largest.get(track)!.value;
    const a = rangeFetch([], h.evictedThrough(track), (g) => h.groupLast(track, g)!, largest, start, end, descending);
    if ("invalid" in a) return this.refuseFetch(id, RequestError18.INVALID_RANGE, a.invalid, this.mediaFetches);
    const f: MediaFetch = { id, track, what, start, end: a.endLocation, descending, accepted: false };
    const snap = this.fetchQueue.length === 0 ? this.admissible(f) : undefined;
    if (!snap) {
      if (this.fetchQueue.length >= this.fetchLimit) this.dropCancelled();
      if (this.fetchQueue.length >= this.fetchLimit) {
        return this.refuseFetch(id, RequestError18.EXCESSIVE_LOAD, `${this.fetchQueue.length} FETCHes already waiting`,
          this.mediaFetches);
      }
      this.fetchQueue.push(f);
      this.mediaFetches.queued++;
      this.log(`FETCH ${id} ${track} ${what} queued behind ${this.serving.size} being served`);
    } else {
      this.serving.set(id, snap.bytes);
    }
    this.fetchTracks.set(id, track);
    const final = this.ended && a.endLocation.group === largest!.group && a.endLocation.object === largest!.object + 1n;
    try {
      await unstalled(this.conn.acceptFetch(id, { endOfTrack: final ? 1 : 0, endLocation: a.endLocation }));
    } catch (e) {
      const waiting = this.fetchQueue.indexOf(f);
      if (waiting >= 0) this.fetchQueue.splice(waiting, 1);
      this.serving.delete(id);
      this.fetchTracks.delete(id);
      // A queued FETCH no longer in the queue was dropped as cancelled while its FETCH_OK was being written, and counted then.
      if (snap || waiting >= 0) await this.mediaFetchFailed(f, e as Error);
      this.admit();
      return;
    }
    f.accepted = true;
    if (snap) await this.serveMediaFetch(f, snap);
    else this.admit();
  }

  /**
   * The peer has cancelled FETCH id: @openmoq 0.7.0 raises no event for it, but the session no longer has
   * it, or holds it as COMPLETED.
   */
  private cancelled(id: bigint): boolean {
    const s = this.conn.session.getIncomingFetch(id);
    return !s || s.state === FetchState.COMPLETED;
  }

  private dropCancelled(): void {
    for (const f of [...this.fetchQueue]) {
      if (!this.cancelled(f.id)) continue;
      this.fetchQueue.splice(this.fetchQueue.indexOf(f), 1);
      this.fetchTracks.delete(f.id);
      this.mediaFetches.cancelled++;
      this.log(`FETCH ${f.id} ${f.track} ${f.what} cancelled by the peer while queued`);
    }
  }

  /**
   * The snapshot FETCH f starts from, if it may start now: fewer than fetchLimit are being served, and
   * the in-flight snapshots plus its own hold at most the window plus its largest block.
   */
  private admissible(f: MediaFetch): Snapshot | undefined {
    if (this.serving.size >= this.fetchLimit) return;
    const h = this.history!;
    const snap = h.snapshot(f.track, f.start, f.end);
    const { window, largestBlock } = h.heldBytes();
    if ([...this.serving.values()].reduce((n, b) => n + b, snap.bytes) <= window + largestBlock) return snap;
  }

  /** Start the queued media FETCHes, in order, while admissible. */
  private admit(): void {
    for (let f = this.fetchQueue[0]; f; f = this.fetchQueue[0]) {
      if (this.cancelled(f.id)) { this.dropCancelled(); continue; }
      const snap = f.accepted ? this.admissible(f) : undefined;
      if (!snap) return;
      this.fetchQueue.shift();
      this.serving.set(f.id, snap.bytes);
      void this.serveMediaFetch(f, snap);
    }
  }

  /**
   * The response stream from the snapshot taken when it started (FetchHistory.snapshot), up to FETCH_OK's
   * End Location. Every await but the pacer's runs under the stall timer.
   */
  private async serveMediaFetch(f: MediaFetch, snap: Snapshot): Promise<void> {
    const h = this.history!;
    const a = rangeFetch(snap.objects, snap.evictedThrough, (g) => h.groupLast(f.track, g)!,
      this.largest.get(f.track)!.value, f.start, f.end, f.descending);
    try {
      if ("invalid" in a) throw new Error(a.invalid);
      const stream = await unstalled(this.conn.openFetchStream(f.id));
      for (const it of a.items) {
        if (it.unknown) {
          await unstalled(this.conn.sendFetchEndOfRange(stream, false, it.group, it.object));
          continue;
        }
        await this.pacer.wait(it.payload.length);
        await unstalled(this.conn.sendFetchObject(stream, { groupId: it.group, subgroupId: 0n, objectId: it.object,
          publisherPriority: MEDIA_PRIORITY, payload: it.payload }));
      }
      await unstalled(this.conn.closeFetchStream(stream));
      const served = a.items.filter((it) => !it.unknown).length;
      const lost = a.items.find((it) => it.unknown);
      this.mediaFetches.served++;
      this.mediaFetches.objects += served;
      if (lost) this.mediaFetches.beyondWindow++;
      this.log(`FETCH ${f.id} ${f.track} ${f.what} served ${served}${lost ? ` +unknown to ${lost.group}.${lost.object}` : ""} `
        + `end ${f.end.group}.${f.end.object}`);
    } catch (e) {
      await this.mediaFetchFailed(f, e as Error);
    } finally {
      this.serving.delete(f.id);
      this.fetchTracks.delete(f.id);
      this.admit();
    }
  }

  private async mediaFetchFailed(f: MediaFetch, e: Error): Promise<void> {
    const status = await this.conn.abortIncomingFetch(f.id).then((r) => r.status, () => "already-terminal");
    const ours = status === "aborted";
    if (ours) this.mediaFetches.failed++; else this.mediaFetches.cancelled++;
    this.log(`FETCH ${f.id} ${f.track} ${f.what} ${ours ? "failed, reset" : "cancelled by the peer"}: ${e.message}`);
  }

  private logFetchWindow(): void {
    const { media, rungs } = this.o, s = this.o.fetchWindowS ?? FETCH_WINDOW_S;
    const blocks = fetchWindowBlocks(s, media.gapS);
    const pace = this.o.fetchKbps !== undefined ? `${this.fetchKbps} kbit/s, set by --fetch-kbps`
      : `${this.fetchKbps.toFixed(0)} kbit/s, ${this.o.fetchShare ?? FETCH_SHARE} × the ${livePayloadKbps(media, rungs).toFixed(0)} `
        + "kbit/s live payload rate of src and the rungs";
    this.log(`FETCH serving on for src and the rungs: window ${s} s = ${blocks} blocks of every track, about `
      + `${(blocks * blockPayloadBytes(media, rungs, 0) / 1e6).toFixed(1)} MB of payload at block 0's size, up to twice that with the answers in flight; `
      + `paced to ${pace}, all answers together`);
  }

  /**
   * FETCH_OK with the End Location (§10.13), then the response stream: each item in order and FIN.
   * A write that fails leaves the response incomplete, so the FETCH is reset, never ended with FIN;
   * when the peer had already ended it, it counts as cancelled.
   */
  private async serveCatalogFetch(id: bigint, what: string, a: { items: FetchItem[]; endLocation: Location }): Promise<void> {
    try {
      await this.conn.acceptFetch(id, { endOfTrack: 0, endLocation: a.endLocation });
      const stream = await this.conn.openFetchStream(id);
      for (const it of a.items) {
        if (it.unknown) await this.conn.sendFetchEndOfRange(stream, false, it.group, it.object);
        else await this.conn.sendFetchObject(stream, { groupId: it.group, subgroupId: 0n, objectId: 0n,
          publisherPriority: CATALOG_PRIORITY, payload: this.o.catalog });
      }
      await this.conn.closeFetchStream(stream);
    } catch (e) {
      const status = await this.conn.abortIncomingFetch(id).then((r) => r.status, () => "already-terminal");
      const ours = status === "aborted";
      if (ours) this.fetches.failed++; else this.fetches.cancelled++;
      this.log(`FETCH ${id} catalog ${what} ${ours ? "failed, reset" : "cancelled by the peer"}: ${(e as Error).message}`);
      return;
    }
    this.fetches.served++;
    const served = a.items.filter((it) => !it.unknown).length;
    const lost = a.items.find((it) => it.unknown);
    this.log(`FETCH ${id} catalog ${what} served ${served}${lost ? ` +unknown to ${lost.group}.0` : ""} `
      + `end ${a.endLocation.group}.${a.endLocation.object}`);
  }

  private failed(track: string, n: TrackCounters, what: string): void {
    n.failed++;
    const now = performance.now();
    const f = this.failLog.get(track);
    if (f && now - f.at < FAIL_LOG_MS) { f.since++; return; }
    this.log(`${track}: ${what}${f ? ` (${f.since} more failures since the last report)` : ""}; ${n.failed} in all`);
    this.failLog.set(track, { at: now, since: 0 });
  }

  private async sendCatalog(): Promise<void> {
    const subs = this.subs.get(CATALOG_TRACK)!.filter((s) => s.ready);
    if (subs.length === 0) return;
    const group = this.nextCatalogGroup();
    await Promise.all(subs.map((s) => this.sendCatalogTo(s, group)));
  }

  private nextCatalogGroup(): bigint {
    const g = this.catalogGroup++;
    this.largest.get(CATALOG_TRACK)!.note(g, 0);
    return g;
  }

  /** One catalog object as the whole group: object 0 on subgroup 0, END_OF_GROUP, then FIN. */
  private async sendCatalogTo(s: Sub, group: bigint): Promise<void> {
    const n = this.counters.get(CATALOG_TRACK)!;
    if (!admits(s.window, group, 0)) return;
    try {
      const stream = await this.conn.openSubgroup(s.alias, group, 0n, {
        requestId: s.requestId, endOfGroup: true, defaultPriority: true,
        subgroupIdMode: SubgroupIdMode.ZERO, firstObject: true,
      });
      await this.conn.sendObject(stream, 0n, this.o.catalog);
      await this.conn.closeSubgroup(stream);
      n.sent++;
    } catch (e) {
      this.failed(CATALOG_TRACK, n, `group ${group}: ${(e as Error).message}`);
    }
  }

  private async send(d: Datagram, b: number): Promise<void> {
    const n = this.counters.get(d.track)!;
    // A dropped datagram stands for loss on the wire: the track has still sent it.
    this.largest.get(d.track)!.note(d.group, d.object);
    this.history?.add(d.track, b, d);
    if (this.o.drop?.(d)) { n.dropped++; return; }
    // A copy: a subscription can close while a datagram is being written.
    for (const s of [...this.subs.get(d.track)!]) {
      if (!s.ready || b < s.fromBlock || !admits(s.window, d.group, d.object)) continue;
      try {
        await this.writeDatagram(() => this.conn.sendDatagram(s.alias, BigInt(d.group), BigInt(d.object), d.payload,
          { requestId: s.requestId }));
        n.sent++;
      } catch (e) {
        this.failed(d.track, n, `datagram ${d.group}.${d.object}: ${(e as Error).message}`);
      }
    }
  }

  /**
   * One datagram write after the ones already queued. The source and the rungs' tasks send at the
   * same time; two writes at once would find the datagram stream's writer taken and fail.
   */
  private writeDatagram(write: () => Promise<void>): Promise<void> {
    const w = this.datagramWrites.then(write);
    this.datagramWrites = w.catch(() => {});
    return w;
  }

  private async runBlocks(): Promise<void> {
    const { media, rungs } = this.o;
    const gapMs = media.gapS * 1000;
    const tStart = performance.now();
    const t0Us = Math.trunc(Date.now() * 1000);
    const lateMs = this.o.lateMs ?? LATE_MS;
    let sent = 0;
    for (let b = 0; !this.stopped && (this.o.blocks === undefined || b < this.o.blocks); b++) {
      const slot = tStart + b * gapMs;
      await until(slot);
      if (this.stopped) break;
      const late = performance.now() - slot;
      this.blocksStarted.all++;
      this.blocksStarted.maxLateMs = Math.max(this.blocksStarted.maxLateMs, Math.round(late));
      if (late > lateMs) {
        this.blocksStarted.late++;
        this.log(`LATE block ${b}: source starts ${Math.round(late)} ms after its slot`);
      }
      // The plain track's objects go out at the block's slot too, on their own queue: a slow
      // stream doesn't hold up the datagrams.
      if (this.o.plain) {
        const objs = plainObjects(media, b, t0Us);
        this.plainQueue = this.plainQueue.then(() => this.sendPlain(objs));
      }
      await this.sendBlock(b, media.objects(b, t0Us), rungs, gapMs);
      sent++;
    }
    await Promise.all(this.repairQueues.values());
    if (sent === this.o.blocks && !this.stopped) this.ended = true;
  }

  /**
   * A block of the plain track to each subscriber: a subgroup stream per group, opened at the group's
   * first object (FIRST_OBJECT set) and ended with FIN after its last (the header's END_OF_GROUP bit
   * set). A subscriber joins at a group start, so a player starts at a key frame, unless its filter
   * names a start Location inside a group.
   */
  private async sendPlain(objs: PlainObject[]): Promise<void> {
    const name = this.o.plain!;
    const n = this.counters.get(name)!;
    for (const o of objs) {
      if (this.plainCut) return;
      this.largest.get(name)!.note(o.group, o.object);
      for (const s of [...this.subs.get(name)!]) {
        if (!s.ready || !admits(s.window, o.group, o.object)) continue;
        let p = this.plainStreams.get(s);
        try {
          if (!p) {
            const atStart = s.absolute && BigInt(o.group) === s.window.start.group && BigInt(o.object) === s.window.start.object;
            if (!o.groupStart && !atStart) continue;
            const stream = await this.conn.openSubgroup(s.alias, BigInt(o.group), 0n, {
              requestId: s.requestId, endOfGroup: true, hasExtensions: true, defaultPriority: true,
              subgroupIdMode: SubgroupIdMode.ZERO, firstObject: o.groupStart,
            });
            // Closed, or stop() gave up waiting, while the stream was being opened.
            if (this.plainCut || !this.subs.get(name)!.includes(s)) {
              void this.conn.resetSubgroup(stream).catch(() => {});
              continue;
            }
            p = { group: o.group, stream };
            this.plainStreams.set(s, p);
          }
          await this.conn.sendObject(p.stream, BigInt(o.object), o.payload, o.properties);
          n.sent++;
          if (o.groupEnd) {
            this.plainStreams.delete(s);
            await this.conn.closeSubgroup(p.stream);
          }
        } catch (e) {
          this.failed(name, n, `object ${o.group}.${o.object}: ${(e as Error).message}`);
          if (p) { this.plainStreams.delete(s); void this.conn.resetSubgroup(p.stream).catch(() => {}); }
        }
      }
    }
  }

  /**
   * Block b's source (--pace-source: spread over that fraction of the block period), then its repair
   * is encoded and handed to each rung's queue. Paced (--pace-repair), each rung's repair for the block
   * is spread over that fraction of the block period from when the rung starts it, behind the rung's
   * earlier blocks, so the rungs interleave by slot and a slow rung delays only itself, not the next
   * block's source. Unpaced, the rungs go back to back in rung order on one queue.
   */
  private async sendBlock(b: number, objects: Uint8Array[], rungs: number[], gapMs: number): Promise<void> {
    const { paceSource = 0, paceRepair = 0, media, coder = "isal" } = this.o;
    const { codec } = FEC_CODERS[coder];
    const k = layoutBlock(objects.map((o) => o.length)).k;
    const repair = new Map<string, Datagram[]>();
    const t0 = performance.now();
    this.sourceBlock = b;
    this.history?.begin(b, k);
    let j = 0;
    for (const d of blockDatagrams(b, objects, rungs, media.blocksPerGroup, coderFor(codec).encode, codec)) {
      if (d.track === SOURCE_TRACK) {
        if (paceSource) await until(t0 + j * paceSource * gapMs / k);
        await this.send(d, b);
        j++;
      } else {
        if (!repair.has(d.track)) repair.set(d.track, []);
        repair.get(d.track)!.push(d);
      }
    }
    this.history?.sourceOut(b);
    for (const [track, list] of repair) {
      const key = paceRepair ? track : "repair";
      const prev = this.repairQueues.get(key) ?? Promise.resolve();
      this.repairQueues.set(key, prev.then(() => this.sendRepair(b, list, paceRepair * gapMs))
        .catch((e: unknown) => this.fatal(`${track} block ${b}: ${(e as Error).stack ?? e}`)));
    }
  }

  /** One rung's repair for one block, spread over spanMs from now (0: back to back). */
  private async sendRepair(b: number, list: Datagram[], spanMs: number): Promise<void> {
    const tRel = performance.now();
    for (const [n, d] of list.entries()) {
      if (this.stopped) return;
      if (spanMs) await until(tRel + n * spanMs / list.length);
      await this.send(d, b);
    }
  }

  summary(): string {
    const { all, late, maxLateMs } = this.blocksStarted;
    return `blocks ${all} late ${late} (max ${maxLateMs} ms after the slot); ` + this.tracks.map((t) => {
      const c = this.counters.get(t)!;
      return `${t} sent ${c.sent} dropped ${c.dropped} failed ${c.failed} subs ${this.subs.get(t)!.length}`;
    }).join("; ") + `; fetch served ${this.fetches.served} refused ${this.fetches.refused} failed ${this.fetches.failed} `
      + `cancelled ${this.fetches.cancelled}` + (this.history ? `; ${this.mediaSummary()}` : "");
  }

  private mediaSummary(): string {
    const m = this.mediaFetches;
    return `media fetch served ${m.served} refused ${m.refused} failed ${m.failed} cancelled ${m.cancelled} `
      + `queued ${m.queued} objects ${m.objects} beyond-window ${m.beyondWindow}`;
  }

  /** The session's QUIC datagram counters: what "sent" above handed to QUIC that never left or was lost. */
  async quicSummary(): Promise<string> {
    const d = await this.datagramStats();
    return d ? `quic datagrams expired ${d.expiredOutgoing} lost ${d.lostOutgoing}` : "quic datagram stats unavailable";
  }
}
