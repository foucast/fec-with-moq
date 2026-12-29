# fec-publisher

A TypeScript publisher for the three-track catalog's FEC tracks, in Node, over Playa's MoQT
(`@openmoq/webtransport` 0.7.0 from npm, draft 18 over WebTransport with the FAILS client). It
publishes a clip for a FEC player and for a player without FEC:

| Track | What | How |
|---|---|---|
| `catalog` | `catalogJson` of `web/fec-decoder` (MSF draft-02: `video`, `src`, `rep1..N`) | a subgroup stream per group, a new group every 2 s and at each SUBSCRIBE; FETCH, standalone or joining: the catalog object of each group asked for, from the last 16 |
| `video` | the clip's frames as LOC objects, for a player without FEC (`plainObjects`) | a subgroup stream per group (GOP) |
| `src` | one plain repair-format object per source symbol (`sourceObjects`) | OBJECT_DATAGRAM; FETCH with `--serve-fetch` (off by default): the last 30 s of what was sent |
| `rep1..N` | each rung's slice of the global repair symbols (the coder's encoder, `repairObjects`) | OBJECT_DATAGRAM, after the block's source; FETCH as `src` |

**The code, `--coder`.** `isal` (the default) is the Cauchy Reed-Solomon code of ISA-L, codec 2 on the
wire; `swif` is the random linear code of RFC 8681, codec 3 (`web/fec-decoder`, "The codes it
decodes"). The coder sets the catalog's `x-fec` `scheme` and `codec` (`rs-cauchy-gf256` and 2, or
`rlc-gf256` and 3; `packagingMetadata` carries the scheme), the encoder, and the codec byte of every
`src` and `rep` datagram. A FETCH for `src` or a rung is answered with the datagrams' bytes as they
were sent, so it carries the same codec. A receiver reads the code from the catalog, so no other
setting is needed. Any other value is refused at startup (exit 2).

The source objects are the clip's frames as `props_len:u16 | LOC properties | payload`, the LOC
timestamp in the draft-18 encoding, a block of `--objects` frames every `--gap` seconds, frame i of
block b stamped t0 + b × gap + i × gap / n. The `video` track carries the same frames and timestamps,
one frame per object: the timestamp as the object's LOC property, the frame as its payload, group = the
source's group, object q * n + i for frame i of the group's q-th block (0 .. GOP - 1). From the LOC
objects on, the bytes are checked against reference vectors: `test/producer.test.ts` against
`web/fec-decoder`'s `media-vectors.json` (`src`, `rep1..3`), `test/plain.test.ts` against
`plain-vectors.json` and `plain-vectors-gop24.json` (`video`'s addresses, properties and payloads).

How it sends:

- **Source before repair, and before encoding.** A block's `src` datagrams are all sent before its
  repair is encoded (`blockDatagrams` is a generator), then each rung's repair follows as a task of
  its own: the next block's source starts at its slot whatever a rung still has to send of the block
  before. A rung sends its blocks in order; unpaced, the rungs share one queue, in rung order. The
  datagram writes themselves go one at a time, in the order they are asked for: the session's
  datagram stream takes one writer at a time.
- **Pacing, on by default.** `--pace-source F` spreads a block's source over F of the block period and
  `--pace-repair F` each rung's repair over F of it, from when the rung starts the block (after its
  source). The defaults are 0.5 and 0.4; `--pace-source 0 --pace-repair 0` sends back to back. The two
  must add up to less than 1, so that a block's source and repair fit in one block period; the
  publisher refuses to start otherwise (exit 2). A block whose source starts more than 50 ms after its
  slot is logged as `LATE block B: source starts N ms after its slot`, and the STATS and DONE lines
  count them (`blocks N late N (max N ms after the slot)`): the LOC timestamps follow the slot, so a
  publisher that falls behind adds that much latency at the player. Pacing is on by default because back to back
  loses datagrams at a realistic bitrate: the datagrams queue in the publisher's QUIC stack and expire
  there or are dropped unsent, with no error to the publisher. On a 1080p60 AV1 clip at 4.5 Mbps, at 0 %
  loss through a local moqx, about 40 % of the datagrams didn't arrive without pacing. With 0.5 / 0.4
  all of them arrived in two runs out of four; the other two each lost a burst in one episode on a
  loaded machine (23 and 691 datagrams, up to 7 %). Pacing is not a guarantee. The STATS and DONE log
  lines carry the session's QUIC counters (`quic datagrams expired N lost N`), which show such losses on
  the publisher's side. Two more paced 1080p runs, with the player and a Node subscriber (1-minute
  load 2.3 at the start, 4.7 and 11.1 at the end), expired 38 and 198 datagrams, and the
  second lost 9 more. Both publishers also drifted, about 2 s and 3 s behind the slot clock after 37 s,
  because each block's paced repair held up the next block's source. With the repair on per-rung
  tasks, a 1080p run at a load of 2.2 to 9.7 started every block within 126 ms of its slot (3 LATE)
  and expired 47 datagrams. In another run the load rose from 2.5 to 19.9; the publisher
  didn't get the CPU for a block's source and encoding within the period, fell up to 20 s behind
  (LATE on every block from 15 s on) and expired 3515. The lag is bounded only while the machine has
  the CPU for it.
- **Checks before sending.** Every block of the clip is checked at startup (an object over 65535 B, a
  payload over the 1152 B datagram ceiling, k + m over 256), and so is the largest datagram against the
  session's `maxDatagramSize`; the publisher refuses to start (exit 2, or 1 after connecting) with a
  message instead of failing mid-run.
- **Subscription filters.** A SUBSCRIBE's filter (draft 18 §5.1.2: none, NextGroupStart, LargestObject,
  AbsoluteStart, AbsoluteRange) is applied when the subscription is accepted: the track's Largest Object
  (the largest group and object it has sent, a datagram dropped by `--drop-src` included) fixes the
  window, SUBSCRIBE_OK carries it as LARGEST_OBJECT, and the subscriber gets only the objects inside the
  window. A NextGroupStart subscription to a rung therefore starts at the next group, which with
  `--gop-frames` is the next GOP, not the next block. A subscription to `src` or a rung whose filter
  names no start Location (none, LargestObject, NextGroupStart) also starts at a block start: the
  next block whose source hadn't started when the subscription was accepted, the same block on `src`
  and on every rung. A player subscribed to several of them gets each block's source and repair whole
  from its first block, never a block's repair with too little of its source; a rung accepted between
  a block's source and its repair skips that block's repair. A catalog SUBSCRIBE gets a new catalog group,
  after the Largest Object. Objects sent while SUBSCRIBE_OK is being written are not sent to the new
  subscription. An AbsoluteRange's end stops the objects, but no PUBLISH_DONE follows it. A
  REQUEST_UPDATE on a subscription ends it: the publisher installs no Largest Location provider for
  subscriptions, so @openmoq 0.7.0 answers REQUEST_ERROR and ends the subscription with PUBLISH_DONE
  UPDATE_FAILED (from the @openmoq 0.7.0 source; not exercised by a test or a run).
- **The plain track's streams.** Block b's `video` objects go out at the block's slot, on a queue of
  their own so a slow stream doesn't hold up the datagrams. Each subscriber gets a subgroup stream per
  group, opened at the group's first object with FIRST_OBJECT and ended with FIN after its last, the
  header's END_OF_GROUP bit set. A new subscriber to `video` starts at the next group start, also under
  LargestObject, whose window would otherwise open mid-group, so that a player without FEC starts at a
  key frame. moqx subscribes with LargestObject, so through moqx a player
  starts at the next GOP. Only a filter that names a start Location (AbsoluteStart, AbsoluteRange) can
  open a stream mid-group. A stream cut by `stop()` mid-group is reset, not ended with FIN.
- **Session lifecycle.** A subscription is registered before its SUBSCRIBE_OK is written, and gets
  datagrams once it is accepted. Send failures are logged at the first one and then at most every 5 s
  per track. If the session closes before `stop()`, the publisher logs `SESSION-DEAD` and exits with
  status 4. `stop()` waits up to 2 s for the block being sent, its repair and the plain track's
  queue, then resets the plain track's open streams and sends PUBLISH_DONE (TRACK_ENDED) to each
  subscription. A subscription closed while a datagram is written or a stream is opened doesn't
  affect the others; a stream opened for one that closed meanwhile is reset.
- **The catalog's FETCH.** A FETCH for `catalog` (draft 18 §10.12), standalone or joining, relative
  or absolute:
  - **What is answered.** A Joining FETCH's range comes from its subscription's Joining Location, the
    Largest Location its SUBSCRIBE_OK carried, so the answer ends at the group before the one that
    SUBSCRIBE started, whatever was sent since; a Joining FETCH that arrives while its subscription is
    pending is answered as SUBSCRIBE_OK goes out. FETCH_OK carries the End Location asked for, or
    {Largest group, 1} if the range runs past it, and the response stream holds object 0 of each
    catalog group asked for, from the last 16, in the requested group order (GROUP_ORDER 2
    descending, anything else ascending), then FIN. Older groups asked for are one End of Unknown
    Range: first in ascending order, so the first object's Group ID Delta is relative to the marker
    (§11.4.4.2, "Prior Group ID … the values from the End of Range indicator"), and last in descending
    order. A write that fails resets the FETCH instead of ending it with FIN. The catalog is the same
    bytes in every group; if it ever changes during a run, the last 16 groups need their own bytes
    kept.
  - **The refusals.** REQUEST_ERROR INVALID_RANGE with no catalog group yet, a Start after the Largest
    Object, or an End before the Start; INVALID_JOINING_REQUEST_ID for a Joining FETCH whose
    subscription has closed; DOES_NOT_EXIST for a track we don't publish.
  - **What moqx does** (seen on moqx `68fb30e`). moqx normally answers a catalog FETCH from its own
    cache; with `MOQX_CACHE=false` it sends a player's Joining FETCH on to the publisher as a
    standalone FETCH of the group it reported, and Playa's default `catalogBootstrap` (`auto`,
    SUBSCRIBE plus a Joining FETCH) joins through the publisher's answer. It refuses a Joining FETCH
    that arrives while its own upstream SUBSCRIBE is still pending; Playa then fetches that group with
    a standalone FETCH, which reaches the publisher the same way.
  - **The counters.** The STATS and DONE lines count the FETCHes: `fetch served N refused N failed N
    cancelled N`, cancelled being a FETCH the peer ended before the response did (Playa cancels its
    FETCH when the subscription's newer group arrives first). These are the catalog's, and the
    refusals of any other track; with `--serve-fetch`, FETCHes for `src` and the rungs have their own.
- **FETCH for `src` and the rungs** (`--serve-fetch`, off by default; `video` is always refused with
  NOT_SUPPORTED, and without the flag so are `src` and the rungs):
  - **Off by default: no Datagram flag.** A live `src` or rung object is a datagram; draft 18 §11.4.4.1
    marks its fetched copy with the Datagram flag (0x40), which @openmoq 0.7.0 cannot set (its encoder
    always writes a Subgroup ID). A relay that holds the live datagram and receives the fetched copy
    without the flag sees two Forwarding Preferences for one object, a Malformed Track (§9.1), and
    must end its downstream subscriptions. Turn it on only where that cannot happen (a relay without a
    cache, `MOQX_CACHE=false`, or a direct test), until the flag can be set.
  - **Known issue: the End of Unknown Range through moqx.** @openmoq/transport 0.7.0 writes draft 18's
    End of Range marker with an extra Object Payload Length byte (0), which moqx does not expect, so
    moqx closes the publisher's session and every live track with it. A FETCH for `src` or a rung that
    reaches back past `--fetch-window` carries that marker. A catalog FETCH for groups older than the
    last 16 writes the same marker, so it likely closes the session too when moqx sends it on
    (`MOQX_CACHE=false`), even without `--serve-fetch` (from the @openmoq 0.7.0 source; not exercised by
    a test or a run). Fixed upstream in openmoq/moq-playa
    [969cdff](https://github.com/openmoq/moq-playa/commit/969cdff851976e8baa0dfff8f47da8c09afb4db5),
    not yet released; bump @openmoq/transport and @openmoq/webtransport when it is.
  - **What is answered.** Every datagram of `src` and the rungs is kept as sent (one dropped by
    `--drop-src` included), every rung whether or not anyone subscribed to it, for the last
    `--fetch-window` seconds of blocks whose source is out, plus the block being sent. A FETCH,
    standalone or joining, gets the objects in its range with their group, object and payload as sent,
    Subgroup ID 0 and priority 128. What it asks for before the window is one End of Unknown Range,
    first in ascending order (at the last Location asked for, or the window's floor) and last in
    descending order. A Joining FETCH ends at the Largest Location its subscription's SUBSCRIBE_OK
    carried; a datagram subscription starts at the next block, so the rest of the block it joined in
    comes from neither.
  - **The descending marker** sits at Start, or at the next group's start when Start is past the
    track's last object in its group, so the unknown range is covered read in Location order. Read so,
    it also claims the oldest served group's objects below its last one (§11.4.4.2 says "between the
    last serialized Object ... and this Location"); read in delivery order it would instead leave that
    group's objects after Start uncovered. The catalog, one object per group, is exact either way.
  - **FETCH_OK on arrival.** A FETCH is checked when it arrives (track, joining range, INVALID_RANGE,
    room in the queue) and gets FETCH_OK at once, with the End Location and End of Track of the track as
    it is then; only its response stream may wait. A REQUEST_UPDATE on it gets REQUEST_UPDATE_OK with
    the track's current Largest Location (from the @openmoq 0.7.0 source; not exercised by a run, and
    the tests check only the provider the publisher installs). End of Track is 1 only once a run given a
    block count has sent every block and its repair, and the range runs to the end; a CLI run never has
    a block count (`--secs` and Ctrl-C end it with `stop()`), so it never sends End of Track 1.
  - **Admission.** At most 1 + rungs answers are written at once, and only while what they hold (the
    objects each took when it started) is at most the window plus its largest block, so the answers
    in flight never hold more than that beyond the window. Further FETCHes wait, in arrival order, in
    a queue of 1 + rungs, then answer from the window as it is when they start: what left it meanwhile
    is in the unknown range, and nothing past FETCH_OK's End Location is sent. A FETCH arriving with
    the queue full (after dropping any the peer cancelled) is refused with EXCESSIVE_LOAD, which 0.7.0
    sends with Retry Interval 0, "should not be retried" (§10.6.2): a last resort. Memory: the window
    is up to 295 kB of payload per block (256 datagrams of 1152 B), 44 MB at 30 s and a 0.2 s gap, and
    the answers in flight at most as much again; the startup log states the estimate at block 0's size.
    `npm run bench` measures an answer's CPU and event-loop delay from the window against regenerating
    the blocks, and `node bench/history-memory.ts` the window's memory.
  - **Pacing.** All the answers together are paced, next to the live datagrams, to `--fetch-share`
    (0.15) × the live payload rate of `src` and every rung, or to `--fetch-kbps` when it is given. The
    publisher works that rate out at startup from the clip, not by measuring: the payload of every block
    of one loop, source and repair datagrams, over the loop's duration, each datagram counted at its
    full payload size, as in the window estimate. The startup log states the resulting kbit/s and
    whether it came from the share or from `--fetch-kbps`. With the default rungs, the 360p clip above
    gives 1181 kbit/s, so 177 kbit/s, and the 1080p clip (`--gop-frames 120`) 6735 kbit/s, so
    1010 kbit/s.
  - **Where 0.15 comes from.** The load check against moqx `68fb30e` below capped the relay's link at
    1.5 × the live rate: 0.15 × passed (197 kbit/s for the 360p clip, 0.15 × the 1313 kbit/s that
    stream measured on the wire with its packet overhead, so the payload rule above gives a little
    less), 0.3 × and 0.45 × did not. The share assumes the path carries at least 1.5 × the live rate;
    a tighter link needs a lower share. 1080p hasn't been checked.
  - **How long an answer takes.** At 0.15 × the live rate, one block of every track takes about
    `--gap` / 0.15 (1.3 s at 0.2 s), and the full window of every track about 6.7 × `--fetch-window`
    (200 s at 30 s). A FETCH of one track takes its share of that.
  - **Stalls.** An answer whose FETCH_OK, stream opening, write or FIN makes no progress for 10 s is
    reset; waiting for the pacer or in the queue doesn't count, and there is no overall deadline.
  - **The counters.** `media fetch served N refused N failed N cancelled N queued N objects N
    beyond-window N`: queued are those that waited, objects those sent, beyond-window the answers with
    an unknown range.

**Not here (yet):**

- FETCH for `video`: refused with NOT_SUPPORTED (and for `src` and the rungs without `--serve-fetch`);
- the Datagram flag on a fetched `src` or rung object (see above);
- END_OF_GROUP datagrams (`--repair-eog`);
- the "repair after the source left the send buffer" policy: repair is only queued after its block's
  source, in one datagram queue;
- H.264 input: AV1 only, since its sequence header travels in band and a LOC frame needs no decoder
  description.

**Decisions and known limits:**

- **`--drop-src` is a functional test, not a measure of FEC.** It is i.i.d. loss on the source before
  the wire; the numbers under netem, random and burst loss, are under "Under real loss (netem)" below.
- **Two MoQT stacks, both draft 18.** The publisher runs npm `@openmoq/webtransport` 0.7.0 and the
  player the Playa fork at `60d877a` (`fec-with-moq-v2`); the recorded runs used these versions.
- **No catch-up after a late block.** A block that starts late paces its source from when it actually
  starts, not from its slot, so its overdue source doesn't go out in a burst. The lag shrinks only by
  the spare time of later blocks (the period minus the source's share and the encoding).
- **A `blocked` datagram is lost unseen.** The FAILS datagram writer ignores a `blocked` result from
  `writeDatagram`: such a datagram is neither sent nor counted as `failed` by the publisher. Known limit.
- **A late datagram subscription starts at the next block.** A subscription to `src` or a rung whose
  filter names no start Location starts at the next block whose source hasn't started, the same block
  for every datagram track, rather than at each track's next group. With several blocks per group
  (`--gop-frames`), a rung accepted between a block's source and its repair skips that block's repair.
- **1080p under loss.** The paced 1080p runs were repeated under netem loss; see "Under real loss
  (netem)" below.

## Publisher options

| Option | Default | What |
|---|---|---|
| `--url` | | the relay's WebTransport URL |
| `--hash` | | SHA-256 of the relay's self-signed certificate (hex) |
| `--ns` | | the namespace to announce |
| `--media` | | the AV1 mp4 to publish, looped |
| `--objects` | 12 | frames per block |
| `--gap` | 0.2 | block period, in seconds |
| `--gop-frames` | `--objects` | frames per GOP, i.e. per MoQ group (a multiple of `--objects`) |
| `--rungs` | 0.15,0.15,0.15 | each repair rung's fraction of a block's source symbols; `''` for no repair |
| `--drop-src` | 0 | fraction of `src` datagrams dropped before sending (simulated loss) |
| `--seed` | 7 | seed of the `--drop-src` draw |
| `--pace-source` | 0.5 | fraction of the block period a block's source is spread over |
| `--pace-repair` | 0.4 | fraction of the block period each rung's repair is spread over, after the source |
| `--catalog-interval` | 2 | seconds between catalog groups |
| `--plain-track` | video | the plain track's name in the catalog; `''` for no plain track |
| `--serve-fetch` / `--no-serve-fetch` | off | answer FETCH for `src` and the rungs (the catalog's is always answered) |
| `--fetch-window` | 30 | seconds of blocks a FETCH for `src` and the rungs is answered from, rounded half to even to whole blocks, at least one |
| `--fetch-share` | 0.15 | the pace of all FETCH answers for `src` and the rungs together, as a share of the live payload rate of `src` and every rung; over 0 and at most 1 |
| `--fetch-kbps` | | the same pace in kbit/s; when given, it overrides `--fetch-share` |
| `--coder` | isal | the FEC code: `isal` (Reed-Solomon, codec 2) or `swif` (RFC 8681, codec 3) |
| `--secs` | | stop after this many seconds (default: run until Ctrl-C) |

## Files

| Path | What |
|---|---|
| `src/mp4.ts` | the first video track of an mp4: sample bytes, key flags, AV1 codec string, size, frame rate |
| `src/media.ts` | blocks of frames (`cutBlocks`), LOC objects and their timestamps |
| `src/plain.ts` | one block's `video` objects: address, LOC property, frame |
| `src/producer.ts` | one block's `src` and `rep<r>` datagrams, source before encoding; the startup limit checks; simulated loss on `src` |
| `src/publisher.ts` | announce, answer SUBSCRIBE and FETCH (the catalog's; `src`'s and the rungs' with admission, pacing and the stall timeout), send the catalog and the blocks |
| `src/fetch.ts` | a FETCH's range against the objects a track holds: the objects, the unknown range, FETCH_OK's End Location |
| `src/history.ts` | the window of `src` and rung datagrams a FETCH is answered from, and each block's k for the scheduled Locations |
| `src/filter.ts` | a SUBSCRIBE's filter, its window from the Largest Object, SUBSCRIBE_OK's LARGEST_OBJECT |
| `src/collector.ts` | the other end, for checks: datagrams back into blocks, decoded with the code the catalog names (`catalogCollector`), datagrams of another codec dropped and counted apart (`gather`) |
| `src/fetch-check.ts` | `subscribe-check --fetch`'s verdict: what the subscription got that a FETCH answer neither carried nor covered with an unknown range; the blocks of the FETCH interval |
| `src/connect.ts` | the draft-18 `MoqtConnection` over the FAILS WebTransport client, pinned to the relay's certificate hash; the session's datagram ceiling and QUIC datagram counters |
| `src/cli.ts`, `src/options.ts` | the publisher's command line and its options and defaults |
| `scripts/subscribe-check.ts` | a Node subscriber through the relay: counts objects per track, compares each block's datagrams with what was sent, rebuilds each block with the catalog's code and compares its frames with the clip; FETCHes `src` and rung ranges and checks them against the subscription |
| `scripts/player-check.mjs` | the Playa FEC test page (moq-playa `fec-with-moq-v2`), headless in the system Chrome |

## Tests

```sh
npm install        # Playa 0.7.0, FAILS WebTransport (prebuilt addon), fec-decoder as file:../fec-decoder
                   # allowScripts in package.json lets npm run FAILS' install script, which fetches the addon
npm run typecheck
npm test           # node --test; the mp4 test needs ffmpeg with libsvtav1, else it is skipped
```

The reference vectors (`test/plain-vectors*.json`, and `web/fec-decoder/test/media-vectors.json`) are generated from the Python reference implementation (fecmoq) by `scripts/fec_plain_vectors.py` and `scripts/fec_media_vectors.py` at the repository root. The codec 3 tests of `test/collector.test.ts` use `web/fec-decoder/test/swif-vectors.json` and `catalog-vectors.json`, from the same implementation by `scripts/fec_vectors.py` and `scripts/fec_catalog_vectors.py`; each names the commit its file came from.

## Run it against a local moqx

Node 24 runs the `.ts` files directly. One terminal per long-running command.

```sh
RUN=$XDG_RUNTIME_DIR/fec-publisher-$(date +%s); mkdir -p $RUN/certs; cd $RUN
MOQX=moqx-fec-$$   # a container name of your own; others may run moqx on the same machine
# 1. a certificate (ECDSA P-256, at most 14 days) and its hash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 10 -subj /CN=localhost \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -keyout certs/key.pem -out certs/cert.pem && chmod 644 certs/key.pem
HASH=$(openssl x509 -in certs/cert.pem -outform der | sha256sum | cut -d' ' -f1)
# 2. moqx (0.3.8+: older ones end a datagram-only session after 60 s)
docker run -d --rm --name $MOQX -p 127.0.0.1:4473:4433/udp -v $RUN/certs:/certs:ro \
  -e MOQX_CERT=/certs/cert.pem -e MOQX_KEY=/certs/key.pem -e MOQX_PICO_ENABLE=false ghcr.io/openmoq/moqx:latest
#    add -e MOQX_CACHE=false to send each FETCH on to the publisher instead of answering from moqx's cache
#    (the catalog FETCH behaviour described above was seen on moqx 68fb30e; :latest may differ)
# 3. a clip: AV1, 360p60, a key frame every 12 frames (a GOP is a block of 12)
ffmpeg -f lavfi -i testsrc2=size=640x360:rate=60 -t 10 -c:v libsvtav1 -preset 10 -g 12 -crf 50 \
  -svtav1-params irefresh-type=2:pred-struct=1 -pix_fmt yuv420p clip.mp4
# 4. the publisher (in web/fec-publisher); --drop-src 0.05 drops 5% of the src datagrams before sending
node src/cli.ts --url https://127.0.0.1:4473/moq-relay --hash $HASH --ns fec-$RANDOM --media $RUN/clip.mp4 \
  [--rungs 0.15,0.15,0.15 | --rungs ''] [--drop-src 0.05] [--gop-frames 120] \
  [--pace-source 0 --pace-repair 0] [--coder isal|swif] [--secs 60]
```

A realistic clip, the prototype's defaults (1080p60, a 2 s GOP, so `--gop-frames 120`: ten 12-frame blocks per
group). With CBR and no hierarchy, no frame is near the 65535 B limit:

```sh
ffmpeg -f lavfi -i testsrc2=size=1920x1080:rate=60 -vf noise=alls=8:allf=t -t 20 -c:v libsvtav1 -preset 10 \
  -g 120 -b:v 4500k -svtav1-params rc=2:irefresh-type=2:pred-struct=1:hierarchical-levels=0 -pix_fmt yuv420p clip1080.mp4
```

**Check with the Node subscriber** (same namespace, while the publisher runs): it subscribes to the
catalog, `src` and the first `--take` rungs, then prints one JSON object:

- the objects per track;
- per block, the datagrams that arrived against those sent (k source and each taken rung's slice,
  from the catalog and the clip), in `datagrams` and `shortDetail`;
- how many blocks arrived intact, were recovered, were lost, or had no datagram at all (`missing`);
- the catalog's `scheme` and `codec`, and how many datagrams didn't parse (`malformed`) or carried
  another codec than the catalog's (`codecMismatch`).

It decodes with the code the catalog's `x-fec` names, and refuses (exit 2) a catalog that names none
it decodes. A datagram of another codec is dropped and left out of what arrived.

Counted are the blocks from the first one where `src` and every taken rung have each delivered a
datagram, after every block that had a datagram before the last rung's SUBSCRIBE_OK, and before the
last block seen. moqx can start a late subscriber's rungs one or more groups after its `src`; the
blocks before that are the join, not losses. It exits 1 if `src` or a taken rung delivered no
datagram, no block was counted, the last counted block falls short of what `--secs` at the catalog's
block period should reach from the first block after the last SUBSCRIBE_OK (`leastLastBlock`: 5 % and
3 blocks of slack), a frame differs from the clip's, a datagram carried another codec than the catalog's, or a check it was asked for fails: `--expect-all` (every datagram sent arrived; at `--drop-src 0`),
`--expect-recovered MIN` (at least MIN blocks recovered and none lost). `--catalog-fetch` also sends a
relative Joining FETCH once the catalog's SUBSCRIBE_OK is in (not the pending-subscription path Playa uses) and takes the catalog from whichever delivers it
first; it fails unless the FETCH brings the catalog group of the Joining Location, with the
subscription's bytes and a FIN (or, when SUBSCRIBE_OK carried no Largest Location, unless it is refused
with INVALID_RANGE). Started while another subscriber holds the catalog, through moqx with
`MOQX_CACHE=false` and a long `--catalog-interval`, only the publisher's answer to that FETCH can bring
the catalog within the check's 10 s.

`--fetch TRACK:G0-G1[:desc]` (repeatable) sends a standalone FETCH of groups G0 to G1 of `src` or a rung
once `--secs` have passed, while still subscribed (`:desc` asks for descending group order), and waits up to `--fetch-secs` (30) for each to end. It
fails unless each gets FETCH_OK and FIN, every fetched object carries the catalog's codec, every fetched
object the subscription also received has the same bytes, and every object the subscription received in the range was fetched or lies inside an End
of Unknown Range, read in Location order as the publisher writes it: an ascending marker covers the
range up to it, a descending one from it up to the oldest served group's last object. The output's `fetch` lists each answer (`objects`, `unknown`, `sameBytes`, `differ`,
`notInSubscription`, `codecMismatch`, `missed`, the time it took) and decodes the fetched groups' blocks with the
subscription's datagrams alone and with the fetched objects added (`lostLive`, `repairedByFetch`,
`lostWithFetch`), their frames compared with the clip. `blockDelayMs` is the median, p95 and maximum
delay of a decoded block, from its slot (its first frame's LOC timestamp) to the arrival of its k-th
datagram; both ends read the same clock only on one machine. With `--fetch`, `interval` gives the
datagram loss, the lost blocks and `blockDelayMs` again over the blocks whose slot falls between the
first FETCH sent and the last one ended (`interval.blocks`, first and last block); `--interval-secs D`,
for a run without `--fetch`, stays subscribed D seconds after `--secs` and measures that stretch.

```sh
node scripts/subscribe-check.ts --url https://127.0.0.1:4473/moq-relay --hash $HASH --ns NS --media $RUN/clip.mp4 \
  --take 3 --secs 10 [--expect-all | --expect-recovered 1] [--catalog-fetch] [--fetch src:G0-G1 ...]
```

**Check FETCH for `src` and the rungs through moqx.** Checks 1 to 4 below passed against moqx `68fb30e`,
and so did checks 2 and 4 with two blocks per group; each check's result follows it. Start the
publisher with `--serve-fetch` and follow moqx's log next to it: `docker logs -f $MOQX 2>&1 | grep -i 'upstream fetch'`
beside the publisher's `FETCH N <track> ... served` lines shows which FETCHes moqx sent on. The groups
in `--fetch` are absolute: block b is group b / blocks per group from the start of the run, and the
publisher's `SUBSCRIBED src ... from G.O` line gives the group the subscription started at. A FETCH of
`src:0-1000000` asks for the whole track: the part older than `--fetch-window` comes back as the
unknown range, the rest is the full window (through moqx, that unknown range hits the known issue
above). Since a fetched copy has no Datagram flag, also look for MALFORMED_TRACK in moqx's log and for
a PUBLISH_DONE that ends the live subscription (subscribe-check's `tracks` stop growing, the publisher
logs `UNSUBSCRIBED`):

1. cache on, `src` subscribed, a whole-group FETCH of a group the subscription got
   (`--fetch src:G-G`): does moqx ask the publisher for the group's tail? Yes: moqx served the group
   from its cache and asked the publisher only for what follows its last object (empty here). No
   MALFORMED_TRACK, and a second subscriber stayed subscribed throughout with no block lost.
2. a FETCH of `rep3` with nobody subscribed to it (`--take 2 --fetch rep3:G0-G1`): forwarded and served.
   It was, with every object.
3. the publisher with `--drop-src 0.05`, a FETCH of groups the subscription got: does moqx ask the
   publisher for the dropped objects (`notInSubscription` > 0 with the publisher's FETCH line), or
   answer from its cache without them? It asks: one upstream FETCH per dropped object, plus each
   group's tail. The fetched copies, without the Datagram flag, filled the holes in moqx's cache with
   no MALFORMED_TRACK and no PUBLISH_DONE on the live subscription. A fetched copy of an object moqx
   already held never came up, since moqx asks upstream only for what it lacks.
4. moqx with `-e MOQX_CACHE=false`: every FETCH reaches the publisher. All three did (`src`, `rep3`, and
   `src` with `:desc`), each answered with the subscription's bytes and a FIN.

**Load check: FETCH next to the live datagrams.** It sets the `--fetch-share` default. Through moqx with
`MOQX_CACHE=false`, the relay's egress (netem as below) capped at about 1.5 × the baseline's live rate
(all tracks), with a queue of about 100 ms at that rate (`limit` in packets ≈ rate in bit/s × 0.1 /
9600, for 1200-byte packets) so that FETCH traffic shows as delay and loss. The metrics are taken over
the FETCH interval only, since the live seconds before it would dilute them: the subscriber's
`interval` object, and the publisher's LATE lines for the blocks in `interval.blocks`. `--fetch-secs`
must let the slowest arm finish: at least 1.2 × the window's bytes (every track, `--fetch-window` s of
the live rate) ÷ `--fetch-kbps`, that is 1.2 × 30 s ÷ the arm's fraction of the live rate: 240 s at
0.15 ×, 120 s at 0.3 ×, 80 s at 0.45 ×. A FETCH that runs past it ends the run with "not FIN", and the
run is void, not a pass. Each FETCH starts at the window's floor and not at group 0, so that its answer
carries no End of Unknown Range (the known issue above) while its load is still nearly the whole
window.

```sh
docker exec $MOQX-tc tc qdisc add dev eth0 root netem rate ${RATE}bit limit $LIMIT
# with FETCH, N >= 3 runs per --fetch-kbps (0.15, 0.3 and 0.45 x the live rate): the full window of src and
# every rung; FETCH_SECS 240, 120 and 80. FLOOR: a group just inside the window when the FETCH goes out,
# (seconds from the publisher's start to the FETCH - --fetch-window + a few seconds) / (--gap x blocks per group)
node scripts/subscribe-check.ts ... --take 3 --secs 40 --fetch-secs $FETCH_SECS \
  --fetch src:$FLOOR-1000000 --fetch rep1:$FLOOR-1000000 --fetch rep2:$FLOOR-1000000 --fetch rep3:$FLOOR-1000000
# baseline, N >= 3 runs: the live tracks only, over a stretch as long as the longest interval.secs of the FETCH runs
node scripts/subscribe-check.ts ... --take 3 --secs 40 --interval-secs $INTERVAL
# LATE blocks inside the interval, from the publisher's log (FIRST and LAST: interval.blocks)
awk -v a=$FIRST -v b=$LAST '$2 == "LATE" { n = $4 + 0; if (n >= a && n <= b) c++ } END { print c + 0 }' publisher.log
```

Per run, the same seed and clip, all three over the interval: LATE blocks, the datagram loss
(`interval.datagrams.lossPct`) and `interval.blockDelayMs`. A rate passes when, in every run, LATE
blocks are at most the baseline's maximum, datagram loss at most the baseline's maximum + 1
percentage point, and the p95 delay at most the baseline's maximum + 10 %; the default share is the
highest that passes. Against moqx `68fb30e`, with the 360p clip (live rate 1313 kbit/s
on the wire, netem `rate 1970000bit limit 21`, 3 runs per arm; the baseline's maxima: p95 112 ms, no
loss, 19 LATE blocks, from one stall of the test machine): 0.15 × (197 kbit/s) passed in every run
(p95 114 ms, no loss, no LATE block); 0.3 × (394 kbit/s) missed the delay limit of 123.2 ms in one run
of three (p95 124 ms); 0.45 × (591 kbit/s) missed it in every run (p95 175 to 176 ms; its 0.7 % loss
was within the limit). Every answer had FETCH_OK, a FIN and the subscription's bytes, and no session
closed. So the default share is 0.15.

Checks 2 and 4 also passed with `--gop-frames 24 --objects 12` (two blocks per group, with `:desc`
FETCHes), so the object stride and the descending order cross moqx; those FETCHes ended inside the
window, so the descending marker did not cross it. The load arm with two blocks per group passed too,
at 197 kbit/s (p95 115 to 121 ms against a limit of 124.3 ms, no loss, no LATE block).

**Check with the Playa FEC player.** Build the examples of moq-playa `fec-with-moq-v2`. Its
`FEC-WITH-MOQ.md` expects a `fec-with-moq` checkout next to it; `FEC_DECODER_SRC` points the build at
this repository's decoder instead. pnpm comes through corepack (`corepack enable`, or prefix `corepack`):

```sh
git clone --branch fec-with-moq-v2 https://github.com/foucast/moq-playa.git moq-playa
cd moq-playa
FEC_DECODER_SRC=/path/to/fec-with-moq/web/fec-decoder/src corepack pnpm install --frozen-lockfile
FEC_DECODER_SRC=/path/to/fec-with-moq/web/fec-decoder/src corepack pnpm -r build   # also builds examples/dist/
npx --yes http-server examples/dist -a 127.0.0.1 -p PAGE_PORT                     # serve the pages
```

`player-check` loads Playwright from that checkout's `node_modules`, so `PLAYA` must be the checkout
where `pnpm install` ran:

```sh
PLAYA=/path/to/moq-playa node scripts/player-check.mjs --page http://127.0.0.1:PAGE_PORT \
  --url https://127.0.0.1:4473/moq-relay --ns NS --hash $HASH --fec 3 [--cb subscribe|auto | --demo] \
  [--drop-src 0.05] [--max-abandoned 0] [--min-frames 900] [--bootstrap-clean] --secs 30
```

`--fec N` is the number of repair rungs the player takes (`0`: FEC stage on, no repair; `''`: FEC off,
the player plays the plain `video` track). The output is
the page's record: state, frames decoded, gaps between drawn frames, and the FEC stage's counters
(`blocksWhole`, `blocksRecovered`, `blocksAbandoned`, `sourceLost`, `repairSymbols`, and `wrongCodec`, the
symbols dropped because their codec is not the catalog's), with `ok` and the
checks that `failed`; it exits 1 if one fails. At least `--min-frames` frames (1) must be decoded. With
the FEC stage on, at most `--max-abandoned` blocks (0) may be abandoned or missing, at any loss, and
`wrongCodec` must be 0, as in subscribe-check (a FEC stage that doesn't report `wrongCodec` gets that
check listed in `notChecked`, not passed); with
`--drop-src P` (the loss the publisher was started with) the FEC stage must also have lost source and
recovered blocks. The frames floor is the caller's: 30 s of a 60 fps clip is 1800 frames. On the
shared, loaded 4-CPU machine, headless Chrome decoded 1738 to 1776 of them at 360p but
only 104 and 335 at 1080p, so there a 1080p run checks the FEC stage, not playback. `--demo` opens `demo.html` instead, which uses Playa's default
`catalogBootstrap`. `--bootstrap-clean` runs Playa at the debug log level and fails if its catalog
bootstrap left the SUBSCRIBE plus Joining FETCH path (a `[catalog-bootstrap] attempt failed` or
`falling back` line, or the MSF-01 "nonconforming" error); the output's `bootstrap` holds the
`[catalog-bootstrap]` lines. To watch it, open
`examples/fec-with-moq/demo.html?url=…&ns=…&ver=draft-18&fec=1&rungs=3&overlay=1&certHash=$HASH`.

**Under real loss (netem).** Start moqx with `--cap-add NET_ADMIN` and run `tc` in its network
namespace from a sidecar, so nothing changes on the host. A qdisc on the relay's `eth0` root drops what
the relay sends: to each subscriber independently, and the ACKs and control back to the publisher.
An ifb device on `eth0`'s ingress adds loss on what reaches the relay, the publisher's datagrams
included:

```sh
docker run -d --rm --name $MOQX-tc --network container:$MOQX --cap-add NET_ADMIN alpine:3 sleep infinity
docker exec $MOQX-tc apk add -q iproute2
docker exec $MOQX-tc tc qdisc add dev eth0 root netem loss random 3%   # or: loss gemodel 0.77% 25% (bursts)
docker exec $MOQX-tc tc -s qdisc show dev eth0                         # sent / dropped
docker exec $MOQX-tc tc qdisc del dev eth0 root
```

moqx sends with UDP GSO by default, and netem drops a GSO batch as one packet. Mount a config with
`enable_gso: false` at `/etc/moqx/config.yaml` for per-packet loss at high bitrates.

Measured (360p AV1, about 19 datagrams per block, default pacing, loss on the relay's egress, 2–3 runs
per cell unless noted; versions as listed under Known limits), share of blocks lost, Node subscriber /
Playa FEC player:

| Loss | No repair | 3 rungs of 15 % (≈47 % overhead) | 1 rung of 15 % (player, 1 run) |
|---|---|---|---|
| random 1 % | 12.6 % / 17.4 % | 0.2 % / 0.5 % | 0.7 % |
| random 3 % | 39.4 % / 38.4 % | 0 % / 0 % | 0.7 % |
| random 5 % | 56.6 % / 58.9 % | 0.2 % / 0.5 % | 3.4 % |
| bursts, ~3 % average | 20.3 % / 21.4 % | 1.3 % / 1.7 % | 6.1 % |
| random 3 % each way (1 run) | 71 % / 71 % | 3.2 % / 4.1 % | – |

- Without repair, block loss follows 1 − (1 − p)^19. Under bursts, the blocks still lost had lost more
  datagrams in a row than their 9 repair symbols.
- 1080p (3 % random, 3 rungs): the player abandoned about 2 % of blocks, the same as with no netem, so
  the losses there come from the publisher and the host.
- The test machine was shared and loaded, so decoded frames and stalls measure the machine; the block
  counts carry the comparison.

Stop with Ctrl-C (or `--secs`), then `docker rm -f $MOQX-tc $MOQX; rm -rf $RUN` (no `-tc` container without netem).
