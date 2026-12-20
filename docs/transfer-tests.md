# Transfer tests for the SWIF backend (T9)

No TypeScript, no player: the Python publisher and the Python subscriber only. Every scenario
runs with `FECMOQ_CODER=isal` and `FECMOQ_CODER=swif`, same seeds.

Machine: Intel Core i7-6600U @ 2.60 GHz (laptop, governor `powersave`), kernel 7.0.0-48-generic,
Python 3.14.4, gcc 15.2.0, ISA-L 2.31.1 (`libisal2` package unpacked locally).
SWIF has no SIMD, ISA-L does: CPU time and any lateness result are for these implementations,
not for the two codes.

## Part A: loopback matrix (simulated loss over real MoQT, no relay)

`--blocks 200 --gap 0.05 --seed 7`, 12 objects per block, rungs 3 x 15 %. Cell = blocks recovered / blocks, with mean erased symbols `e` and mean repair symbols received `r`.

### isal

| take \ drop | 0 | 1 | 2 | 3 | 4 |
|---|---|---|---|---|---|
| 0 | 200/200 (e 0, r 0) | 0/200 (e 11, r 0) | 0/200 (e 22, r 0) | 0/200 (e 33, r 0) | 0/200 (e 41, r 0) |
| 1 | 200/200 (e 0, r 18) | 184/200 (e 11, r 18) | 129/200 (e 22, r 18) | 0/200 (e 33, r 18) | 0/200 (e 41, r 18) |
| 2 | 200/200 (e 0, r 37) | 192/200 (e 11, r 37) | 168/200 (e 22, r 37) | 151/200 (e 33, r 37) | 128/200 (e 41, r 37) |
| 3 | 200/200 (e 0, r 55) | 200/200 (e 11, r 55) | 200/200 (e 22, r 55) | 182/200 (e 33, r 55) | 147/200 (e 41, r 55) |

### swif

| take \ drop | 0 | 1 | 2 | 3 | 4 |
|---|---|---|---|---|---|
| 0 | 200/200 (e 0, r 0) | 0/200 (e 11, r 0) | 0/200 (e 22, r 0) | 0/200 (e 33, r 0) | 0/200 (e 41, r 0) |
| 1 | 200/200 (e 0, r 18) | 184/200 (e 11, r 18) | 129/200 (e 22, r 18) | 0/200 (e 33, r 18) | 0/200 (e 41, r 18) |
| 2 | 200/200 (e 0, r 37) | 192/200 (e 11, r 37) | 168/200 (e 22, r 37) | 151/200 (e 33, r 37) | 128/200 (e 41, r 37) |
| 3 | 200/200 (e 0, r 55) | 200/200 (e 11, r 55) | 200/200 (e 22, r 55) | 182/200 (e 33, r 55) | 147/200 (e 41, r 55) |

swif blocks with e in {r-1, r} (non-asserted): 92/92 recovered. swif blocks that failed although e <= r: 0 of 4000 (limit 1 % per cell).

### Non-MDS rate on real blocks, in-process (no transport)

| repair symbols given | recovered |
|---|---|
| e + 0 | 997/1000 (99.70 %) |
| e + 1 | 1000/1000 (100.00 %) |
| e + 2 | 1000/1000 (100.00 %) |

- codec mismatch refused: ok
- default coder is isal: ok

Checks: all passed.

Command (about 2.5 minutes):

```
LD_LIBRARY_PATH=<dir of libisal.so.2> python scripts/check_loopback_matrix.py --blocks 200 --trials 1000 --out docs/transfer-tests-A.md
```

The script runs `scripts/loopback_fec.py` once per cell and checks every block against the
rules at the top of `scripts/check_loopback_matrix.py`; it exits 0 only if all hold.

What this shows:

- Both coders give the same recovered counts in every cell: the cells are decided by how many
  symbols were erased against how many repair symbols arrived, and no block landed in the
  narrow zone where a non-MDS code can fail (92 blocks had `e` equal to `r` or `r - 1`; all 92
  were recovered).
- The non-MDS cost is visible only in the in-process test on real blocks: with exactly `e`
  repair symbols about 0.3 % of blocks fail (3 of 1000), with `e + 1` and `e + 2` none.

Limits to know:

- `loopback_fec.py` chooses the lost objects at the receiver, and its `reconstruct` calls
  `unpack_repair` without `expect=` and decodes with the process's own coder. A publisher and a
  subscriber with different `FECMOQ_CODER` therefore cannot be tested through this script; the
  mismatch refusal is checked on the wire functions directly (the "codec mismatch" line above),
  and by `tests/test_codec_swif.py`.
- Part A uses uniform random object loss at the receiver, not bursts. Bursts are Part B.

## Part B: real packet loss, bursts of 2 or 3 packets (`tc netem`, local moqx relay)

Python publisher and Python subscriber through a stock moqx relay on this host
(`ghcr.io/openmoq/moqx@sha256:f6462bd2...`, UDP port published on 127.0.0.1, not the public
relays). Source and repair both travel as datagrams (`--source-mapping datagram
--repair-mapping datagram`), so a lost packet is lost for good. Loss is applied on the relay's
egress to the subscriber with `netem loss gemodel p r 100% 0%` (Gilbert-Elliott: the bad state
loses every packet, so the mean burst is 1/r packets and the mean loss p/(p+r)), from a sidecar
container with `NET_ADMIN` in the relay's network namespace (iproute2 7.3.0): no root on the
host, docker only. moqx runs with UDP GSO off, because netem drops a whole GSO batch as one
packet (a test with GSO on gave an observed mean burst of 4.8 packets for a target of 3).

One subscriber per run, because netem drops consecutive packets of the relay's egress and two
subscribers would share each burst. 300 blocks of 12 objects per run (0.2 s per block), rungs
3 x 15 %, deadline 0.5 s after the block's first arrival, three repetitions per cell
(`NETEM_SEED` 1000 + repetition), 1 rung or 3 rungs subscribed. `results/netem/` (ignored by
git) holds every run's logs, arrivals and `summary.json`.

Commands:

```
scripts/run_netem_scenario.py run --coder {isal,swif} --loss L --burst B --take {1,3} --blocks 300 --reps 3 --out results/netem
scripts/run_netem_scenario.py summary results/netem
```

(`scripts/netem_burst.sh up|stats|down <relay-container> <loss%> <burst>` is the netem part; the
runner calls it.) `LD_LIBRARY_PATH` pointed at the unpacked `libisal.so.2` for isal.

Observed loss and burst length come from the subscriber's own arrival records (runs of
consecutive missing source symbols inside a block, so a burst that straddles two blocks is cut
in two, and repair packets sent between source packets also shorten what is seen). The tc
counters agree with the observed loss (for example 2358 dropped of 46183 packets, 5.1 %, for a
5 % target).

Results (blocks recovered at D = 0.5 s, out of 3 x 300; "source only" is what the subscriber
would have had with no repair at all):

| loss % | mean burst | rungs | coder | runs | observed loss % | observed mean burst | off target | blocks recovered | source only | encode p50 / max ms |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 2 | 3 | isal | 1 | 0.00 | 0.00 | 0/1 | 100/100 (100.0 %) | 100/100 (100.0 %) | 0 / 0 |
| 0 | 2 | 3 | swif | 1 | 0.00 | 0.00 | 0/1 | 100/100 (100.0 %) | 100/100 (100.0 %) | 42 / 92 |
| 2 | 2 | 1 | isal | 3 | 1.97 | 1.83 | 0/3 | 900/900 (100.0 %) | 230/900 (25.6 %) | 0 / 1 |
| 2 | 2 | 1 | swif | 3 | 1.97 | 1.75 | 0/3 | 900/900 (100.0 %) | 214/900 (23.8 %) | 41 / 99 |
| 2 | 2 | 3 | isal | 3 | 1.94 | 1.79 | 0/3 | 900/900 (100.0 %) | 224/900 (24.9 %) | 0 / 4 |
| 2 | 2 | 3 | swif | 3 | 1.89 | 1.68 | 0/3 | 900/900 (100.0 %) | 215/900 (23.9 %) | 42 / 109 |
| 2 | 3 | 1 | isal | 3 | 1.88 | 2.57 | 0/3 | 899/900 (99.9 %) | 372/900 (41.3 %) | 0 / 2 |
| 2 | 3 | 1 | swif | 3 | 1.93 | 2.45 | 1/3 | 898/900 (99.8 %) | 345/900 (38.3 %) | 61 / 125 |
| 2 | 3 | 3 | isal | 3 | 1.83 | 2.49 | 0/3 | 900/900 (100.0 %) | 359/900 (39.9 %) | 0 / 2 |
| 2 | 3 | 3 | swif | 3 | 1.96 | 2.33 | 2/3 | 900/900 (100.0 %) | 333/900 (37.0 %) | 46 / 152 |
| 5 | 2 | 1 | isal | 3 | 4.92 | 1.90 | 0/3 | 893/900 (99.2 %) | 33/900 (3.7 %) | 0 / 4 |
| 5 | 2 | 1 | swif | 3 | 4.93 | 1.80 | 0/3 | 896/900 (99.6 %) | 26/900 (2.9 %) | 44 / 133 |
| 5 | 2 | 3 | isal | 3 | 4.89 | 1.81 | 0/3 | 900/900 (100.0 %) | 25/900 (2.8 %) | 0 / 1 |
| 5 | 2 | 3 | swif | 3 | 5.04 | 1.78 | 0/3 | 900/900 (100.0 %) | 24/900 (2.7 %) | 46 / 101 |
| 5 | 3 | 1 | isal | 3 | 4.92 | 2.73 | 0/3 | 883/900 (98.1 %) | 88/900 (9.8 %) | 0 / 2 |
| 5 | 3 | 1 | swif | 3 | 4.88 | 2.57 | 0/3 | 884/900 (98.2 %) | 75/900 (8.3 %) | 40 / 94 |
| 5 | 3 | 3 | isal | 3 | 4.74 | 2.55 | 0/3 | 900/900 (100.0 %) | 90/900 (10.0 %) | 0 / 2 |
| 5 | 3 | 3 | swif | 3 | 4.91 | 2.41 | 1/3 | 900/900 (100.0 %) | 68/900 (7.6 %) | 43 / 117 |
| 10 | 3 | 1 | isal | 3 | 10.00 | 2.76 | 0/3 | 701/900 (77.9 %) | 8/900 (0.9 %) | 0 / 0 |
| 10 | 3 | 1 | swif | 3 | 9.85 | 2.57 | 0/3 | 701/900 (77.9 %) | 4/900 (0.4 %) | 41 / 111 |
| 10 | 3 | 3 | isal | 3 | 9.92 | 2.62 | 0/3 | 900/900 (100.0 %) | 5/900 (0.6 %) | 0 / 2 |
| 10 | 3 | 3 | swif | 3 | 10.02 | 2.45 | 0/3 | 900/900 (100.0 %) | 3/900 (0.3 %) | 44 / 120 |

Reading, for what was measured:

- Observed loss is within 0.5 percentage point of the target in every cell (1.83 to 10.02 %
  for targets of 2, 5 and 10 %).
- Observed mean burst is lower than the target in every cell, by 5 to 22 % (1.68 to 1.90 for a
  target of 2, 2.33 to 2.76 for 3), for both coders. By the criterion of 20 %, 4 of the 60 loss runs are off
  target (swif, observed 2.23 to 2.39 for a target of 3); they are kept in the table and
  counted in the "off target" column, not removed. The swif cells have a slightly shorter
  observed burst than the isal cells (for example 2.33 against 2.49 at 2 %, burst 3, 3 rungs).
  I did not find out why and do not interpret it.
- With 3 rungs, every block was recovered by both coders in every cell (900 of 900). With 1 rung
  both stay at 98 % or more up to 5 % loss. The gaps between the two coders in the "blocks
  recovered" column are all below one percentage point (largest: 0.4 point at 5 % / burst 2 /
  1 rung, in favour of swif).
- Differences only show where the repair runs out: at 10 % loss with 1 rung both recover
  701 of 900 blocks (77.9 %), the same count by coincidence, with different blocks.
- Without repair, almost every block would have been incomplete: "source only" shows 24 to 26 %
  of the blocks complete at 2 % loss with bursts of 2, 37 to 41 % with bursts of 3, 3 to 10 % at
  5 % loss, and under 1 % at 10 % loss.
- Control, no netem, 100 blocks: both coders recover 100 of 100 and the source arrives complete.
  The byte-for-byte comparison of an MPEG-TS output (`cmp out.ts test60.ts`) was not run, because
  `gpac` is not installed here.
- Encode time on the publisher's critical path, as `relay_fec.py pub` reports it, is about
  40 to 60 ms at p50 and up to 150 ms at the maximum for swif (batch encode of the whole block
  after its last source object), against under 5 ms for isal (incremental). The plan flags
  anything above one fifth of the block period (40 ms here). This is more than the 16 to
  21 ms of the microbenchmark (`docs/bench-swif.md`) because here the publisher, the relay in
  docker, the subscriber and netem share one laptop. It stayed under the 200 ms block period
  at p50 and no recovery result shows a stall, but swif is on the critical path in this setup.
- A few swif runs show a longest observed burst of 27 to 33 symbols (4 runs), against at most
  24 for isal. Not investigated; it may be a publisher or relay stall rather than netem.

Not done: the TS `cmp` control (no `gpac`), runs with the public relays (deliberately), any
claim about SWIF against Reed-Solomon beyond these cells (that comparison is for the other
developer's testbed).
