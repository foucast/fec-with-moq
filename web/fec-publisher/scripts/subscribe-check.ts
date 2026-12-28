// A Node subscriber through the relay: SUBSCRIBE to catalog, src and the rungs the catalog lists,
// count objects per track, rebuild each block with web/fec-decoder and compare its frames with the
// clip's, and compare what arrived of each block with what the publisher sends (k source and each
// taken rung's slice, from the catalog and the clip). Only blocks from the first one where src and
// every taken rung have delivered a datagram, after the last rung's SUBSCRIBE_OK and before the last
// one seen are counted (countedBlocks); a block in that range with no datagram at all is lost.
// Prints one JSON summary; exits 1 if src or a taken rung delivered no datagram, no block was
// counted, the last counted block falls short of what --secs at the catalog's block period should
// reach (leastLastBlock), a frame differs, or a check asked for with --expect-all /
// --expect-recovered fails.
//
// --catalog-fetch also sends a relative Joining FETCH (Joining Start 0) with the catalog SUBSCRIBE, once
// SUBSCRIBE_OK is in, and takes the catalog from whichever delivers it first. It fails unless the FETCH
// brings the catalog group of the Joining Location (SUBSCRIBE_OK's Largest Location), with the same
// bytes as the subscription's, and ends with FIN; or, when SUBSCRIBE_OK had no Largest Location,
// unless the FETCH is refused with INVALID_RANGE (draft 18 §10.12.2).
//
// --fetch TRACK:G0-G1[:desc] (repeatable) sends a standalone FETCH of groups G0 to G1 of `src` or a rung once
// --secs have passed, still subscribed (in descending group order with :desc), and waits up to
// --fetch-secs for each to end. It fails unless each gets FETCH_OK and FIN, every fetched object carries
// the catalog's codec, every fetched object the subscription also received has the same bytes, and every
// object the subscription received in the range is fetched or inside an End of Unknown Range
// (missedByFetch, read in Location order); the blocks of the
// fetched groups are decoded with the subscription's datagrams alone and with the fetched objects added,
// and it fails if a decoded frame differs from the clip.
//
// `interval` repeats the datagram loss, the lost blocks and blockDelayMs over the blocks whose slot falls
// in the FETCH interval alone, from the first FETCH sent to the last one ended. --interval-secs D, for a
// baseline without --fetch, stays subscribed D s more after --secs and takes that stretch as the interval.
//
//   node scripts/subscribe-check.ts --url URL --hash HEX --ns NS --media CLIP.mp4 [--take 3] [--secs 15]
//     [--expect-all] [--expect-recovered MIN] [--blocks-out FILE] [--catalog-fetch]
//     [--fetch TRACK:G0-G1[:desc] ... [--fetch-secs 30] | --interval-secs D]
//
// --blocks-out writes every counted block's datagrams per track (received/sent) and its outcome, to
// set beside another subscriber's view of the same blocks.
//
// blockDelayMs is each decoded block's delay, from its slot (its first frame's LOC timestamp) to the
// arrival of the datagram that made it decodable (its k-th): the same clock on both ends, so run it on
// the publisher's machine.
//
// A catalog whose x-fec names no code this check decodes is refused (exit 2). Datagrams are decoded with
// the code it names; one of another codec is dropped, left out of what arrived, and fails the run.

import { readFileSync, writeFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { decodePropertyBlock, RequestError18, type ControlMessage } from "@openmoq/transport";
import { layoutBlock } from "fec-decoder/src/layout.ts";
import { address, rungSlices } from "fec-decoder/src/schedule.ts";
import { connect } from "../src/connect.ts";
import { BlockCollector, catalogCollector, countedBlocks, gather, leastLastBlock } from "../src/collector.ts";
import { blocksInInterval, missedByFetch, type SeenItem } from "../src/fetch-check.ts";
import { MediaBlocks, unpackLocObject } from "../src/media.ts";
import { readVideoTrack } from "../src/mp4.ts";
import { SOURCE_TRACK } from "../src/producer.ts";

const { values: a } = parseArgs({
  options: {
    url: { type: "string" }, hash: { type: "string" }, ns: { type: "string" }, media: { type: "string" },
    take: { type: "string", default: "3" }, secs: { type: "string", default: "15" },
    "expect-all": { type: "boolean", default: false }, "expect-recovered": { type: "string" },
    "blocks-out": { type: "string" }, "catalog-fetch": { type: "boolean", default: false },
    fetch: { type: "string", multiple: true }, "fetch-secs": { type: "string", default: "30" },
    "interval-secs": { type: "string" },
  },
});
const fetchSpecs = (a.fetch ?? []).map((f) => {
  const m = /^([\w-]+):(\d+)-(\d+)(:desc)?$/.exec(f);
  if (!m || Number(m[2]) > Number(m[3])) { console.error(`--fetch ${f}: TRACK:G0-G1[:desc], G0 <= G1`); process.exit(2); }
  return { track: m[1], from: BigInt(m[2]), to: BigInt(m[3]), descending: m[4] !== undefined };
});
if (!a.url || !a.ns || !a.media || (fetchSpecs.length && a["interval-secs"] !== undefined)) {
  console.error("usage: node scripts/subscribe-check.ts --url URL [--hash HEX] --ns NS --media CLIP.mp4 [--take N] [--secs S] "
    + "[--expect-all] [--expect-recovered MIN] [--blocks-out FILE] [--catalog-fetch] "
    + "[--fetch TRACK:G0-G1[:desc] ... [--fetch-secs 30] | --interval-secs D]");
  process.exit(2);
}
/** Wall-clock ms, the clock of the LOC timestamps a block's slot is read from. */
const wall = () => performance.timeOrigin + performance.now();
const say = (l: string) => console.error(`${new Date().toISOString()} [sub] ${l}`);
const te = new TextEncoder(), td = new TextDecoder();
const ns = [te.encode(a.ns)];

// Datagrams can arrive before subscribeTrack() resolves with the alias: keep them by alias.
const aliasTrack = new Map<bigint, string>();
const counts: Record<string, number> = {};
const received: [alias: bigint, group: number, object: number, payload: Uint8Array, at: number][] = [];
const seen = new Set<bigint>();
/** FETCH_OK and REQUEST_ERROR by Request ID. */
const replies = new Map<bigint, ControlMessage>();

const { conn, close } = await connect(a.url, a.hash, (c) => {
  c.onMessage = (m) => { if ((m.type === "FETCH_OK" || m.type === "REQUEST_ERROR") && m.requestId !== undefined) replies.set(m.requestId, m); };
  c.onDatagram = (d) => {
    if (!seen.has(d.trackAlias)) seen.add(d.trackAlias), say(`first datagram on alias ${d.trackAlias}: group ${d.groupId} object ${d.objectId} ${d.payload.length} B`);
    received.push([d.trackAlias, Number(d.groupId), Number(d.objectId), d.payload.slice(), performance.now()]);
  };
});
say(`connected ${a.url}`);

// The catalog: its first object says how many blocks to a group and which rungs exist.
let catalog: { tracks: Record<string, unknown>[] } | null = null;
/** The first catalog object of the subscription, and each one of the FETCH. */
let subscribed: Uint8Array | undefined;
const fetched: Uint8Array[] = [];
interface CatalogFetch { id?: bigint; joining: string | null; objects: [number, number][]; gaps: [number, number][];
  terminal?: string; error?: string }
let catalogFetch: CatalogFetch | undefined;
let fetchClosed: () => void = () => {};
const fetchDone = new Promise<void>((r) => { fetchClosed = r; });
const gotCatalog = new Promise<void>((resolve) => {
  const take = (payload: Uint8Array, from: string) => {
    if (catalog) return;
    catalog = JSON.parse(td.decode(payload));
    say(`catalog from ${from}: ${payload.length} B`);
    resolve();
  };
  void conn.subscribeTrack(ns, te.encode("catalog"), {
    onObject: (o) => {
      if (o.kind !== "data") return;
      counts.catalog = (counts.catalog ?? 0) + 1;
      subscribed ??= o.payload.slice();
      take(o.payload, `group ${o.groupId}`);
    },
  }).then(async (sub) => {
    if (!a["catalog-fetch"]) return;
    const j = sub.initialLargestLocation;
    const f: CatalogFetch = catalogFetch = { joining: j ? `${j.groupId}.${j.objectId}` : null, objects: [], gaps: [] };
    try {
      f.id = await conn.joiningFetch({ joiningFetchType: "relative", joiningRequestId: sub.requestId, joiningStart: 0n, receiver: {
        onObject: (o) => {
          if (o.kind !== "data") { f.gaps.push([Number(o.groupId), Number(o.objectId)]); return; }
          f.objects.push([Number(o.groupId), Number(o.objectId)]);
          fetched.push(o.payload.slice());
          take(o.payload, `FETCH, group ${o.groupId}`);
        },
        onClosed: (t) => { f.terminal = t; fetchClosed(); },
      } });
      say(`Joining FETCH ${f.id} on catalog request ${sub.requestId}, Joining Location ${f.joining ?? "none"}`);
    } catch (e) {
      f.error = (e as Error).message;
      fetchClosed();
    }
  });
});
await Promise.race([gotCatalog, new Promise((_, rej) => setTimeout(() => rej(new Error("no catalog in 10 s")), 10_000))]);

const src = catalog!.tracks.find((t) => t.packaging === "x-fec-source")!;
const fec = src["x-fec"] as { blocksPerGroup: number; blockObjects: number; blockSeconds: number; rungs: string[];
  rungFractions: number[]; scheme?: string; codec?: number };
// The decoder is the one the catalog names; a datagram of another codec is dropped and fails the run.
const named = catalogCollector(fec, fec.blocksPerGroup);
if ("refused" in named) {
  say(`REFUSED catalog: ${named.refused}`);
  await close();
  process.exit(2);
}
const { collector, codec } = named;
say(`catalog scheme ${fec.scheme} codec ${codec}`);
const take = Math.min(Number(a.take), fec.rungs.length);
const want = [SOURCE_TRACK, ...fec.rungs.slice(0, take)];
for (const name of want) {
  const sub = await conn.subscribeTrack(ns, te.encode(name), {});
  aliasTrack.set(sub.trackAlias, name);
  say(`SUBSCRIBED ${name} alias ${sub.trackAlias}`);
}
const tReady = performance.now();

await new Promise((r) => setTimeout(r, Number(a.secs) * 1000));
if (catalogFetch) await Promise.race([fetchDone, new Promise((r) => setTimeout(r, 1000))]);
/** Each --fetch: the objects (group, object, payload), End of Unknown Range markers, and both in the order they came. */
interface TrackFetch { spec: string; track: string; id?: bigint; objects: [number, number, Uint8Array][];
  unknown: [number, number][]; items: SeenItem[]; terminal?: string; error?: string; ms?: number }
const trackFetches: TrackFetch[] = [];
/** The FETCH interval (or --interval-secs' stretch), wall-clock ms. */
let interval: { fromMs: number; toMs: number } | undefined;
if (fetchSpecs.length) interval = { fromMs: wall(), toMs: wall() };
if (a["interval-secs"] !== undefined) {
  interval = { fromMs: wall(), toMs: wall() + Number(a["interval-secs"]) * 1000 };
  await new Promise((r) => setTimeout(r, Number(a["interval-secs"]) * 1000));
}
await Promise.all(fetchSpecs.map(async ({ track, from, to, descending }) => {
  const f: TrackFetch = { spec: `${track}:${from}-${to}${descending ? ":desc" : ""}`, track, objects: [], unknown: [], items: [] };
  trackFetches.push(f);
  const t0 = performance.now();
  let ended: () => void = () => {};
  const done = new Promise<void>((r) => { ended = r; });
  try {
    f.id = await conn.fetch(ns, te.encode(track), { startGroup: from, startObject: 0n, endGroup: to, endObject: 0n,
      ...(descending ? { groupOrder: "descending" as const } : {}), receiver: {
      onObject: (o) => {
        if (o.kind === "data") f.objects.push([Number(o.groupId), Number(o.objectId), o.payload.slice()]);
        else f.unknown.push([Number(o.groupId), Number(o.objectId)]);
        f.items.push({ at: [Number(o.groupId), Number(o.objectId)], unknown: o.kind !== "data" });
      },
      onClosed: (t) => { f.terminal = t; f.ms = Math.round(performance.now() - t0); ended(); },
    } });
    say(`FETCH ${f.id} ${f.spec}`);
    await Promise.race([done, new Promise((r) => setTimeout(r, Number(a["fetch-secs"]) * 1000))]);
  } catch (e) {
    f.error = (e as Error).message;
  }
}));
if (fetchSpecs.length) interval!.toMs = wall();
await close();

const bpg = fec.blocksPerGroup;
const blockOf = (group: number, object: number) => bpg === 1 ? group : group * bpg + Math.floor(object / 256);
const { counts: fecCounts, got, arrivals } = gather(collector, received.map(([alias, group, object, payload, at]) =>
  ({ track: aliasTrack.get(alias) ?? `alias${alias}`, group, object, payload, at })), bpg);
for (const [t, n] of Object.entries(fecCounts)) counts[t] = (counts[t] ?? 0) + n;
/** Each block's arrival times (performance.now) on src and the taken rungs. */
const times = new Map<number, number[]>();
for (const { track, block, at } of arrivals) if (want.includes(track)) times.set(block, [...(times.get(block) ?? []), at]);
const ids = countedBlocks(arrivals, want, tReady);

const clip = readVideoTrack(new Uint8Array(readFileSync(a.media)));
const media = new MediaBlocks(clip, fec.blockObjects, 0, fec.blockObjects * bpg);
const tally = { intact: 0, recovered: 0, lost: 0, missing: 0, frameMismatch: 0 };
const lostDetail: string[] = [];
const sent = { expected: 0, received: 0, missingSrc: 0, missingRep: 0, blocksShort: 0 };
const shortDetail: string[] = [];
const perBlock: Record<number, Record<string, string>> = {};
/** Each counted block's datagrams expected and received, its delay when decoded, and whether it was lost. */
const blockStats = new Map<number, { expected: number; received: number; delay?: number; lost: boolean }>();
/** A decoded block and its slot (wall-clock ms), to place the other blocks' slots. */
let slotRef: { block: number; slotMs: number } | undefined;
for (const b of ids) {
  // k from the block's own datagrams, or (none arrived) from the clip's LOC objects
  const g = got.get(b) ?? {};
  const k = layoutBlock(collector.sizes(b) ?? media.objects(b, Date.now() * 1000).map((o) => o.length)).k;
  const slices = rungSlices(k, fec.rungFractions);
  const expect: Record<string, number> = { [SOURCE_TRACK]: k };
  for (let r = 0; r < take; r++) expect[fec.rungs[r]] = slices[r].stop - slices[r].start;
  let short = 0;
  const stats = { expected: 0, received: 0, delay: undefined as number | undefined, lost: true };
  blockStats.set(b, stats);
  for (const [t, n] of Object.entries(expect)) {
    const have = g[t] ?? 0;
    sent.expected += n;
    sent.received += have;
    stats.expected += n;
    stats.received += have;
    if (have < n) (t === SOURCE_TRACK ? (sent.missingSrc += n - have) : (sent.missingRep += n - have)), short++;
  }
  if (short) {
    sent.blocksShort++;
    if (shortDetail.length < 20) {
      shortDetail.push(`block ${b} (${address(b, 0, bpg).slice(0, 2).join(".")}): `
        + Object.entries(expect).map(([t, n]) => `${t} ${g[t] ?? 0}/${n}`).join(" "));
    }
  }
  perBlock[b] = Object.fromEntries(Object.entries(expect).map(([t, n]) => [t, `${g[t] ?? 0}/${n}`]));
  if (!collector.sizes(b)) { tally.missing++; perBlock[b].status = "missing"; lostDetail.push(`block ${b}: no datagram`); continue; }
  const r = collector.decode(b);
  tally[r.status]++;
  perBlock[b].status = r.status;
  if (r.status === "lost") { lostDetail.push(`block ${b}: k ${r.k} source ${r.source} repair ${r.repair}`); continue; }
  stats.lost = false;
  const slotMs = Number(decodePropertyBlock(unpackLocObject(r.objects[0]).props, 0, { profile: "d18-delta-vi64" }).entries[0].value) / 1000;
  slotRef ??= { block: b, slotMs };
  const kth = times.get(b)?.sort((x, y) => x - y)[r.k - 1];
  if (kth !== undefined) stats.delay = performance.timeOrigin + kth - slotMs;
  const want = media.payloads(b);
  r.objects.forEach((o, i) => {
    if (Buffer.compare(unpackLocObject(o).payload, want[i]) !== 0) tally.frameMismatch++;
  });
}

// The fetched groups' blocks, from the subscription's datagrams alone and with the fetched objects added.
const fetchOut: Record<string, unknown>[] = [];
const decoded = { blocks: 0, lostLive: 0, repairedByFetch: 0, lostWithFetch: 0, frameMismatch: 0 };
const fetchFailures: string[] = [];
if (trackFetches.length) {
  const live = new Map<string, Uint8Array>();
  for (const [alias, group, object, payload] of received) live.set(`${aliasTrack.get(alias)} ${group}.${object}`, payload);
  const withFetch = new BlockCollector(bpg, codec);
  for (const [alias, group, object, payload] of received) withFetch.add(aliasTrack.get(alias) ?? `alias${alias}`, group, object, payload);
  const blocks = new Set<number>();
  for (const f of trackFetches) {
    const reply = f.id === undefined ? undefined : replies.get(f.id);
    const ok = reply?.type === "FETCH_OK" ? reply : undefined, err = reply?.type === "REQUEST_ERROR" ? reply : undefined;
    let same = 0, differ = 0, notLive = 0, wrongCodec = 0;
    for (const [g, o, payload] of f.objects) {
      if (withFetch.add(f.track, g, o, payload) === "codec") wrongCodec++;
      blocks.add(blockOf(g, o));
      const l = live.get(`${f.track} ${g}.${o}`);
      if (!l) notLive++; else if (Buffer.compare(l, payload) === 0) same++; else differ++;
    }
    // What the subscription got in the range, up to FETCH_OK's End Location, that the FETCH neither sent nor marked unknown
    const spec = fetchSpecs[trackFetches.indexOf(f)];
    const end = ok ? [Number(ok.endLocation.group), Number(ok.endLocation.object)] as const : undefined;
    const onTrack = received.filter(([alias]) => aliasTrack.get(alias) === f.track).map(([, g, o]) => [g, o] as const);
    const missed = missedByFetch(onTrack, f.items, spec.descending, Number(spec.from), Number(spec.to), end).map(([g, o]) => `${g}.${o}`);
    fetchOut.push({ spec: f.spec, id: f.id?.toString(), fetchOk: end ? end.join(".") : null, endOfTrack: ok?.endOfTrack ?? null,
      requestError: err ? `${err.errorCode} ${err.errorReason}` : null, objects: f.objects.length, unknown: f.unknown.map((u) => u.join(".")),
      sameBytes: same, differ, notInSubscription: notLive, codecMismatch: wrongCodec, missed: missed.length, missedDetail: missed.slice(0, 10),
      terminal: f.terminal ?? null, ms: f.ms ?? null, error: f.error ?? null });
    if (!ok) fetchFailures.push(`FETCH ${f.spec}: no FETCH_OK (${err ? `REQUEST_ERROR ${err.errorCode} ${err.errorReason}` : f.error ?? "no reply"})`);
    else if (f.terminal !== "fin") fetchFailures.push(`FETCH ${f.spec}: stream ended ${f.terminal ?? "never"}, not FIN`);
    if (differ) fetchFailures.push(`FETCH ${f.spec}: ${differ} object(s) differ from the subscription's`);
    if (wrongCodec) fetchFailures.push(`FETCH ${f.spec}: ${wrongCodec} object(s) of a codec other than the catalog's ${codec}`);
    if (missed.length) fetchFailures.push(`FETCH ${f.spec}: ${missed.length} object(s) the subscription got neither fetched nor marked unknown`);
  }
  for (const b of [...blocks].sort((x, y) => x - y)) {
    decoded.blocks++;
    const liveLost = !collector.sizes(b) || collector.decode(b).status === "lost";
    const r = withFetch.decode(b);
    if (liveLost) decoded.lostLive++;
    if (r.status === "lost") { decoded.lostWithFetch++; continue; }
    if (liveLost) decoded.repairedByFetch++;
    const want = media.payloads(b);
    r.objects.forEach((o, i) => { if (Buffer.compare(unpackLocObject(o).payload, want[i]) !== 0) decoded.frameMismatch++; });
  }
  if (decoded.frameMismatch) fetchFailures.push(`FETCH: ${decoded.frameMismatch} decoded frame(s) differ from the clip`);
}

const failures: string[] = [...fetchFailures];
function spread(xs: number[]) {
  const s = [...xs].sort((x, y) => x - y), at = (q: number) => Math.round(s[Math.min(s.length - 1, Math.floor(q * s.length))]);
  return s.length ? { median: at(0.5), p95: at(0.95), max: Math.round(s.at(-1)!), blocks: s.length } : null;
}
const delays = [...blockStats.values()].flatMap((s) => (s.delay === undefined ? [] : [s.delay]));
let intervalOut: Record<string, unknown> | undefined;
if (interval) {
  const [first, last] = slotRef ? blocksInInterval(slotRef, fec.blockSeconds * 1000, interval.fromMs, interval.toMs) : [1, 0];
  const inside = [...blockStats].filter(([b]) => b >= first && b <= last).map(([, s]) => s);
  const expected = inside.reduce((n, s) => n + s.expected, 0), arrived = inside.reduce((n, s) => n + s.received, 0);
  intervalOut = { secs: +((interval.toMs - interval.fromMs) / 1000).toFixed(1), blocks: [first, last], blocksCounted: inside.length,
    datagrams: { expected, received: arrived, lossPct: expected ? +(100 * (expected - arrived) / expected).toFixed(2) : null },
    lostBlocks: inside.filter((s) => s.lost).length,
    blockDelayMs: spread(inside.flatMap((s) => (s.delay === undefined ? [] : [s.delay]))) };
}
for (const t of want) if (!counts[t]) failures.push(`no ${t} datagram`);
if (ids.length === 0) failures.push("no block counted");
const least = leastLastBlock(arrivals, tReady, Number(a.secs), fec.blockSeconds);
if (ids.length && least !== undefined && ids.at(-1)! < least) {
  failures.push(`last counted block ${ids.at(-1)} short of ${least} (${a.secs} s at ${fec.blockSeconds} s a block)`);
}
const codecWhy = collector.codecFailure();
if (codecWhy) failures.push(codecWhy);
if (tally.frameMismatch) failures.push(`${tally.frameMismatch} frame(s) differ from the clip`);
if (a["expect-all"] && sent.received < sent.expected) failures.push(`${sent.expected - sent.received} datagram(s) missing`);
let catalogOut: Record<string, unknown> | undefined;
if (a["catalog-fetch"]) {
  const f = catalogFetch;
  const reply = f?.id === undefined ? undefined : replies.get(f.id);
  const ok = reply?.type === "FETCH_OK" ? reply : undefined, err = reply?.type === "REQUEST_ERROR" ? reply : undefined;
  const same = subscribed && fetched.length ? fetched.every((p) => Buffer.compare(p, subscribed!) === 0) : null;
  catalogOut = { ...f, id: f?.id?.toString(), sameBytesAsSubscription: same, fetchOk: ok ? `${ok.endLocation.group}.${ok.endLocation.object}` : null,
    requestError: err ? `${err.errorCode} ${err.errorReason}` : null };
  const j = f?.joining;
  if (!f) failures.push("catalog FETCH: never sent");
  else if (j === null) {
    if (err?.errorCode !== RequestError18.INVALID_RANGE) failures.push("catalog FETCH: no Joining Location, yet not INVALID_RANGE");
  } else if (!ok) failures.push(`catalog FETCH: no FETCH_OK (${err ? `REQUEST_ERROR ${err.errorCode} ${err.errorReason}` : f.error ?? "no reply"})`);
  else {
    if (`${ok.endLocation.group}.${ok.endLocation.object}` !== `${j!.split(".")[0]}.${Number(j!.split(".")[1]) + 1}`) {
      failures.push(`catalog FETCH: FETCH_OK End Location ${ok.endLocation.group}.${ok.endLocation.object} for Joining Location ${j}`);
    }
    if (f.objects.at(-1)?.join(".") !== j) failures.push(`catalog FETCH: last object ${f.objects.at(-1)?.join(".") ?? "none"}, not ${j}`);
    if (same === false) failures.push("catalog FETCH: bytes differ from the subscription's catalog");
    if (f.terminal !== "fin") failures.push(`catalog FETCH: stream ended ${f.terminal ?? "never"}, not FIN`);
  }
}
if (a["expect-recovered"] !== undefined) {
  if (tally.recovered < Number(a["expect-recovered"])) failures.push(`recovered ${tally.recovered} < ${a["expect-recovered"]}`);
  if (tally.lost + tally.missing) failures.push(`${tally.lost + tally.missing} block(s) lost`);
}
const out = {
  tracks: counts, scheme: fec.scheme, codec, blocksChecked: ids.length, firstBlock: ids[0] ?? null, lastBlock: ids.at(-1) ?? null,
  leastLastBlock: least ?? null, blockDelayMs: spread(delays), ...(intervalOut ? { interval: intervalOut } : {}),
  ...tally, malformed: collector.malformed, codecMismatch: collector.codecMismatch, datagrams: sent, shortDetail, lostDetail: lostDetail.slice(0, 20),
  ...(catalogOut ? { catalogFetch: catalogOut } : {}),
  ...(fetchOut.length ? { fetch: { answers: fetchOut, decoded } } : {}),
  ok: failures.length === 0, failures,
};
console.log(JSON.stringify(out, null, 1));
if (a["blocks-out"]) writeFileSync(a["blocks-out"], JSON.stringify(perBlock, null, 0).replace(/},/g, "},\n") + "\n");
process.exit(failures.length ? 1 : 0);
