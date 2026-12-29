# SWIF coder microbenchmark

Encode and decode time per block for the `isal` and `swif` backends, measured with
`scripts/bench_coders.py`. No network, no relay. SWIF has no SIMD; ISA-L uses SIMD. The two
numbers are therefore not a comparison of the codes, only of these two implementations on
this machine.

## Machine and build

- CPU: Intel Core i7-6600U @ 2.60 GHz (laptop), frequency governor `powersave`, benchmark
  pinned with `taskset -c 3`. The governor was not changed, so absolute numbers move from run
  to run (see the repeats below).
- Kernel 7.0.0-48-generic, Python 3.14.4, gcc 15.2.0.
- SWIF shim: `make -C native all` (`-fPIC -O3 -std=gnu99`), swif-codec copy under
  `vendor/swif-codec`.
- ISA-L: `libisal.so.2` 2.31.1 (Ubuntu package `libisal2`, unpacked locally and loaded with
  `LD_LIBRARY_PATH`).
- `zfec` not installed, so not measured (that backend has since been removed).

## Commands

```
LD_LIBRARY_PATH=<dir of libisal.so.2> taskset -c 3 python scripts/bench_coders.py --k 131 --repair 0.45 --runs 200
LD_LIBRARY_PATH=<dir of libisal.so.2> taskset -c 3 python scripts/bench_coders.py --k 12  --repair 0.25 --runs 200
```

`decode (m lost)` loses m source symbols and decodes with all m repair symbols (the worst
case). For SWIF the script checks that this loss pattern decodes; it did in every run below.
Block period `gap_s` is 0.2 s (the default of `relay_fec.py`).

## Results, p50 / p95 in ms

k = 131, m = 59, symbol 1100 B (141 KB per block), 200 runs, first run:

| backend | encode | decode (m lost) |
|---|---|---|
| isal | 1.178 / 3.373 | 5.107 / 8.029 |
| swif | 17.200 / 27.017 | 28.715 / 39.904 |

Three more runs of the same command (p50 / p95):

| run | isal encode | isal decode | swif encode | swif decode |
|---|---|---|---|---|
| 2 | 0.635 / 0.968 | 3.215 / 9.838 | 15.847 / 33.181 | 27.562 / 47.857 |
| 3 | 0.632 / 0.943 | 3.329 / 6.431 | 16.209 / 27.339 | 21.720 / 34.029 |
| 4 | 0.763 / 1.811 | 3.870 / 5.683 | 20.667 / 31.351 | 36.643 / 47.268 |

Over the four runs, SWIF encode p50 is 15.8 to 20.7 ms and p95 up to 33.2 ms; SWIF decode p50
is 21.7 to 36.6 ms and p95 up to 47.9 ms.

k = 12, m = 3, symbol 1100 B (13 KB per block), 200 runs:

| backend | encode | decode (m lost) |
|---|---|---|
| isal | 0.051 / 0.065 | 0.075 / 0.104 |
| swif | 0.078 / 0.085 | 0.096 / 0.165 |

ISA-L incremental (parity updated as each source symbol arrives): 0.031 ms after the last
symbol at k = 131, 0.005 ms at k = 12. SWIF incremental is not benchmarked:
`FECMOQ_ENCODE=incremental` is refused for `swif` (the Python accumulation costs about 5 ms
per symbol), so SWIF always encodes the whole block after its last source object.

## Reading

- At k = 131 and m = 59, SWIF batch encode takes 16 to 21 ms at p50 on this machine, which is
  more than ten times ISA-L's. One fifth of the block period is 40 ms: SWIF encode stays under
  it at p50, and its p95 reached 33 ms in the worst run, so there is little margin on a slow
  or loaded machine. This is the encoder sitting on the critical path that the plan asked to
  flag.
- At k = 12, m = 3 both are below 0.2 ms; the difference does not matter there.
- Not measured here: any effect on recovery under loss. This file only reports CPU time.
