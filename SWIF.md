# SWIF coder for fec-with-moq: what was done, how it was tested, what remains

Status on 2026-12-20: the work is on the branch `swif-backend` (from `master` at `087b796`),
pull request #26. `git log master..swif-backend` and `git diff --stat master` are the
authoritative list of changes; this file explains them. The commits are: the C shim and the
swif-codec sources; the Python backend, wire id and catalog with their tests; the vector
generators and reference vectors; the benchmark; the transfer tests; the documentation
(`README.md`, `DESIGN.md`, this file); and, after the maintainer's review, the replacement of the
copied swif-codec sources by a git submodule.

Division of work agreed with the maintainer (Marc Fiuczynski):

1. **Emmanuel Lochin**: swif-codec as a third coder (`zfec`, since removed, `isal`, `swif`) in the Python
   publisher and receiver. This file covers that part.
2. **Ismael**: SWiF in TypeScript (encoder for the TypeScript publisher, decoder for the browser),
   checked against the Python coder, then SWiF versus Reed-Solomon runs on his moqx testbed with
   random and burst loss. Section 5 is the hand-over for that part.

## 1. Who did what

| Who | Tool and model | Effort | Role |
|---|---|---|---|
| Emmanuel Lochin | | | Direction, decisions, approval of each task, code review |
| GitHub Copilot | GPT-5.3-Codex | medium | Wrote the code and the tests of tasks T1 to T6, the fixes of the audit, and the first documentation pass |
| Claude (Claude Code) | Claude Sonnet 5.5 (`claude-sonnet-5-5`) | medium | Read the code and the articles, wrote the work plan given to Copilot, audited Copilot's output twice, then wrote the benchmark (T7), the transfer tests (T9), the documentation additions (T8) and this file |

Claude did not modify Copilot's code or tests. Where a file was touched by both, the split is
given below. Copilot worked from `../copilot-plan.md` (outside the repository), executed one
task at a time on instruction, and the first pass went further than asked (it also wrote the
TypeScript part, T5, which was then removed, see 1.3).

### 1.1 Changes by Copilot (GPT-5.3-Codex, medium)

New files:

| File | Content |
|---|---|
| `native/fecmoq_swif.c` (292 lines) | C shim: `fecmoq_swif_coefs`, `fecmoq_swif_encode`, `fecmoq_swif_decode`. Arguments are validated before swif-codec is called (k >= 1, k + m <= 256, symbol size >= 1, keys < 65536, no NULL), because an `assert` inside swif-codec ends the process. Encoding sums coefficient times symbol over GF(2^8). Decoding does its own Gaussian elimination: it selects an independent subset of the repair symbols it is given and returns 0 with an all-zero `recovered_mask` when they do not determine the missing symbols |
| `native/test_shim.c` (438 lines) | C tests, see 3.1 |
| `native/Makefile` | `make all` builds `libfecmoq_swif.so` from four swif-codec files (`swif_api.c` includes `swif_rlc_api.c`); `make test` builds `test_shim` with AddressSanitizer and UBSan and compares the coefficients to the golden file |
| `native/golden/swif_coefs.json` | Reference coefficients: keys 0 to 3, k in {1, 2, 3, 10, 130} (20 cases) |
| `src/fecmoq/_swif.py` | ctypes loader (`FECMOQ_SWIF_LIB`, next to the package, `native/`, `find_library`) and argtypes |
| `vendor/swif-codec/` | Git submodule of irtf-nwcrg/swif-codec pinned to `5d86635` (Simplified BSD licence). The first commits carried an unmodified copy of `src/` and `LICENCE.txt`; the last commit replaces it by the submodule, as the maintainer asked |
| `scripts/fec_swif_vectors.py` | Generator of the TinyMT32 and coefficient vectors |
| `tests/test_codec_swif.py` (8 tests) | Round trips, non-MDS statistics, prefix property, one repair short, incremental equals batch, edge cases, wire codec 3 |
| `tests/make_test_mp4.sh` | Generates the two mp4 fixtures (GOP 12 and GOP 120) the media tests need, with ffmpeg |
| `web/fec-decoder/test/swif-coefs-vectors.json`, `swif-vectors.json`, `swif-encoder-vectors.json` | The only files left under `web/`; see section 5 |

Modified files:

| File | Change |
|---|---|
| `src/fecmoq/codec.py` (+145) | `SwifCoder` (`encode`, `decode` returning `None` when it cannot resolve), `SwifIncrementalEncoder` (pure Python), coefficient cache, GF(2^8) multiplication table; `"swif"` added to `BACKENDS` and the registry; docstring on non-MDS |
| `src/fecmoq/wire.py` | `CODEC_IDS["swif"] = 3`; header layout unchanged |
| `src/fecmoq/media.py`, `src/fecmoq/ts.py` | `catalog_json(..., coder=)`: `scheme=rlc-gf256` and `codec=3` for swif; ISA-L catalog bytes unchanged |
| `src/fecmoq/moq.py` | `FECMOQ_ENCODE=incremental` is refused with swif (`batch` only) |
| `scripts/relay_fec.py` | passes the coder to `catalog_json` (6 lines) |
| `scripts/fec_vectors.py`, `fec_encoder_vectors.py`, `fec_media_vectors.py`, `fec_schedule_vectors.py`, `fec_catalog_vectors.py` | `--codec` option (default `isal`, output for `isal` identical to before); the "needs ISA-L" exit of the schedule script removed for swif |
| `scripts/setup.sh` | builds the shim when `vendor/swif-codec` is present and carries on if the build fails; if the submodule is empty it prints `git submodule update --init vendor/swif-codec` |
| `.gitignore` | `native/*.so`, `native/test_shim`, `native/*.o`, `tests/fixtures/*.mp4` |
| `NOTICE` | swif-codec copyright and licence text |
| `tests/test_roundtrip.py`, `test_codec_backends.py`, `test_media_fec.py`, `test_block_schedule.py`, `test_three_track_catalog.py`, `test_ts.py`, `tests/README.md` | Tests parametrized over `isal` and `swif`, swif catalog test, swif stays in batch mode, receiver retries a decode that returned `None`, instructions for the mp4 fixtures |
| `README.md` | one sentence on the swif scheme and one table row (the SWIF section is Claude's) |

### 1.2 Changes by Claude (Claude Sonnet 5.5)

In the repository:

| File | Content |
|---|---|
| `scripts/bench_coders.py` | benchmarks `swif` like `isal`, skips missing backends instead of crashing, checks that the swif loss pattern decodes |
| `docs/bench-swif.md` | microbenchmark results (section 3.2) |
| `scripts/check_loopback_matrix.py` | part A of the transfer tests: loss matrix over `loopback_fec.py` with checks |
| `scripts/netem_burst.sh` | `tc netem` Gilbert-Elliott loss on a relay container's egress, without root |
| `scripts/run_netem_scenario.py` | part B: one burst-loss scenario through a local moqx relay, measures the observed loss and burst length |
| `docs/transfer-tests.md` | transfer test results (section 3.3) |
| `DESIGN.md` | subsection "An alternative code: SWIF (experimental)" |
| `README.md` | section "SWIF backend (experimental)" |
| `native/README.md` | build, interface, limits of the shim |
| `pyproject.toml` | a comment: the shim is not a PyPI dependency |
| `SWIF.md` | this file |

Outside the repository (for Emmanuel, not for the pull request): `../copilot-plan.md` (the work
plan and its updates), `../fec-mod-tuto.md` (French tutorial), the audit reports (given in the
conversation, not stored). Local artefacts not to be committed: `certs/` and `results/`
(ignored by git), a Docker image `ghcr.io/openmoq/moqx` and `alpine:3`, and an unpacked
`libisal.so.2` in a scratch directory (ISA-L is not installed on the test machine).

### 1.3 What the audits found and how it was resolved

Two audits of Copilot's output (read-only, in scratch copies) led to the "section 8" fixes in
the plan, which Copilot applied and Claude re-checked:

- Build artefacts were not ignored: fixed in `.gitignore`.
- `setup.sh` aborted for everyone when the shim build failed: guarded.
- `vendor/swif-codec` was a symlink to `../../swif-codec`: replaced first by a copy, then by a git submodule.
- The shim accepted k = 300 or k = 70000 in decode and `coefs` (truncation to 16 bits): rejected, with C tests.
- The golden test rewrote its file in the current directory: now `--write-golden <path>` is explicit.
- `ts.py` added a `codec` field to the ISA-L catalog and `test_media_fec.py` skipped itself without aiomoqt: both undone.
- The pure-Python incremental SWIF encoder (about 5 to 7 ms per symbol, 0.6 to 0.9 s per block against a 0.2 s period) is refused by `moq.py`; it was not moved into C.
- The media tests were skipped for lack of an mp4: `tests/make_test_mp4.sh` now generates the fixtures.
- Copilot's first pass included TypeScript (a SWIF decoder and encoder, TinyMT32 port, vector tests). It had one failing test and changed the ISA-L decoder path, and it belongs to Ismael. It was moved out of the repository to `../ts-reference/fec-decoder/` and `web/` restored; see section 5.

## 2. How the SWIF coder works, in short

Details are in `DESIGN.md` ("An alternative code: SWIF") and `native/README.md`. Repair symbol j
is the sum, over the block's k source symbols, of a coefficient times the symbol, in GF(2^8)
(polynomial 0x11d). The coefficient of source column i comes from a TinyMT32 generator seeded
with the 16-bit key j (the global repair index), drawing `rand256` (low byte of the 32-bit
output) until it is non-zero. It depends only on (j, i), so repair symbol j does not depend on
how many were generated and the rungs stay additive. The code is not MDS: with exactly e repair
symbols for e erasures decoding fails a small fraction of the time (99.70 % recovered on 1000
real blocks), with e + 1 or e + 2 it did not fail in the tests. Limits: k + m <= 256, keys <
65536, no SIMD, no incremental mode for SWIF.

## 3. Tests and benchmarks

### 3.1 Tests and how to run them

Environment of the runs below: Intel i7-6600U laptop, Python 3.14.4, gcc 15.2, Node 22
(without TypeScript support, so the TS tests were built with `tsc`), ISA-L 2.31.1 unpacked
locally, ffmpeg for the mp4 fixtures, Docker for part B.

| Level | Command | Result |
|---|---|---|
| C shim, ASan and UBSan, leak detection | `make -C native test` | passes. Tests: coefficient golden, no zero, prefix property; round trip; round trip with arbitrary key subsets; partial decoding through swif-codec's own decoder; invalid arguments (k = 0, k > 256 or 65535, key 65536, NULL); too few and duplicate keys |
| Python suite | `bash tests/make_test_mp4.sh`, then `FECMOQ_TEST_MP4=tests/fixtures/gop12.mp4 FECMOQ_TEST_MP4_GOP=tests/fixtures/gop120.mp4 python -m pytest tests -q` with `FECMOQ_CODER=isal` and with `FECMOQ_CODER=swif` | 293 passed, 18 skipped in both runs; the skipped ones are the optional `zfec` backend, since removed |
| ISA-L unchanged | repair bytes and TS catalog hashed at `HEAD` and now; `fec_encoder_vectors.py --codec isal` compared to the committed file | identical |
| Vector generators | `fec_vectors.py --codec swif`, `fec_encoder_vectors.py --codec swif` run twice | deterministic, identical to the committed files. `fec_swif_vectors.py` differs, see 5.3 |
| Python against TypeScript (first-pass TS) | 300 random blocks, random repair-key subsets, Python decision against TS decision | 300 of 300 agree, 0 wrong output |
| Loss matrix over real MoQT, no relay | `scripts/check_loopback_matrix.py --blocks 200` | all checks pass |
| Burst loss with netem | `scripts/run_netem_scenario.py` | 62 runs, see 3.3 |

### 3.2 Microbenchmark (`docs/bench-swif.md`)

`python scripts/bench_coders.py --k 131 --repair 0.45 --runs 200` (k = 131, m = 59, 1100 B
symbols), pinned to one core, p50 / p95 in ms; four runs, the laptop's frequency was not fixed:

| | Encode | Decode (59 lost) |
|---|---|---|
| ISA-L | 0.6 to 1.2 / 1.0 to 3.4 | 3.2 to 5.1 / 5.7 to 9.8 |
| SWIF | 15.8 to 20.7 / 27 to 33 | 21.7 to 36.6 / 34 to 48 |

For k = 12, m = 3 both are under 0.2 ms. SWIF has no SIMD and ISA-L does: this compares the two
implementations on one machine, not the two codes.

### 3.3 Transfer tests (`docs/transfer-tests.md`)

Part A (simulated loss at the receiver, real MoQT, 4 rung counts x 5 loss levels x 2 coders, 200
blocks each): both coders give the same recovered counts everywhere; in-process on 1000 real
blocks, exactly e repair symbols recover 99.70 %, e + 1 and e + 2 recover 100 %; a swif object is
refused by an isal receiver; the default coder is ISA-L.

Part B (real loss, stock moqx in Docker, UDP GSO off, netem Gilbert-Elliott on the relay's
egress, one subscriber per run, 300 blocks, 3 repetitions, deadline 0.5 s):

| Loss / mean burst | Rungs | isal recovered | swif recovered |
|---|---|---|---|
| 2 % / 2 | 1 and 3 | 900/900 and 900/900 | 900/900 and 900/900 |
| 2 % / 3 | 1 and 3 | 899/900 and 900/900 | 898/900 and 900/900 |
| 5 % / 2 | 1 and 3 | 893/900 and 900/900 | 896/900 and 900/900 |
| 5 % / 3 | 1 and 3 | 883/900 and 900/900 | 884/900 and 900/900 |
| 10 % / 3 | 1 and 3 | 701/900 and 900/900 | 701/900 and 900/900 |

Control without loss: 100 of 100 for both. Observed loss matches the target within 0.5 point;
the observed mean burst is 5 to 22 % shorter than the target, and 4 of the 60 loss runs (all
swif) fall outside the 20 % tolerance and are flagged. Not to be read as a SWIF versus
Reed-Solomon result: one machine, three repetitions, no SIMD for SWIF.

Points the tests surfaced and did not resolve:

- SWIF batch encode on the publisher's critical path took 40 to 60 ms at p50 and up to 150 ms at the maximum in the full pipeline, against under 5 ms for ISA-L (incremental). The plan flags anything above a fifth of the block period (40 ms). The microbenchmark gives 16 to 21 ms alone, so the rest is contention on one laptop. Recovery results show no stall.
- Four swif runs have a longest observed burst of 27 to 33 symbols, against at most 24 for isal. Not investigated.
- The MPEG-TS byte comparison (`cmp out.ts test60.ts`) was not run (no `gpac` installed).

## 4. What remains for the Python side

- Session notes (`NOTES.md` files exported from the working sessions) are deliberately not in the history.
- `docs/transfer-tests.md` says part A is written by `check_loopback_matrix.py --out docs/transfer-tests-A.md`; the table was pasted into `docs/transfer-tests.md` instead. Make the command and the file agree.
- `SwifIncrementalEncoder` is still exported and tested but unreachable through `moq.py`. Either move the accumulation into the C shim (the plan's preferred option) or remove the class.
- Investigate the encode time on the critical path (a faster accumulation, or encoding from a worker thread) if swif is meant for real-time publishing.
- `scripts/fec_swif_vectors.py` has its own copies of `make_block` and `rung_slices` instead of importing them.
- A run through the public relays and the MPEG-TS `cmp` control were left out on purpose or for lack of `gpac`.

## 5. For Ismael: the TypeScript part (task T5, not done here)

Task T5 of the plan, "TypeScript decoder and encoder", is not part of this branch so that the two
pieces of work do not overlap. Everything below is what is needed to do it and to check it
against the Python coder.

### 5.1 Specification

- **Codec id** in the repair payload: 3 (`CODEC_SWIF`), first byte as for ISA-L: `codec` in the low 7 bits, `0x80` = INDEXED (u16 global repair index after the sizes). `parseRepairObject` and `packRepairObject` must accept 3. Source symbols sent as datagrams use the same header (`pack_repair`), so they carry codec 3 too.
- **Repair key**: the global repair index j (repair object id `q*256 + j`), used as a 16-bit TinyMT32 seed (`(uint16_t)` in swif-codec). With k + m <= 256 it is always below 256.
- **Coefficient** of source column i in repair symbol j: `tinymt32_init(seed = j)`, then for i = 0 .. k-1 draw `tinymt32_generate_uint32() & 0xFF` until the value is non-zero (swif-codec: dense mode, `dt = 15`, `m = 8`). It depends only on (j, i): coefficient rows are prefixes of each other.
- **TinyMT32** parameters (from `swif_prng.c`): `mat1 = 0x8f7011ee`, `mat2 = 0xfc78ff1f`, `tmat = 0x3793fdff`; initialisation and the 8 pre-rounds as in `tinymt32_init`.
- **Field**: GF(2^8), polynomial 0x11d, the same as `gf256.ts`.
- **Encoding**: repair j = sum over i of `coef(j, i) * symbol_i`; the symbols of a block are the 1100-byte (default) symbols of `layoutBlock`, equal length; the encoder takes symbols, not raw objects.
- **Decoding**: the code is not MDS. With the symbols known, build the syndrome of each available repair symbol, then pick an independent subset of the repair symbols by elimination (the lowest-numbered e are singular about 0.3 % of the time, then use more). If no subset determines all the missing symbols, return a failure and wait for more repair; never throw on data.
- **Catalog**: for swif `scheme = "rlc-gf256"` and `codec = 3` in the source track's `x-fec` object. In the media catalog (`media.py`), `packagingMetadata` carries the scheme too, but not `codec`; the MPEG-TS catalog (`ts.py`) has no `packagingMetadata`. For ISA-L nothing changes (`rs-cauchy-gf256`, `codec: 2`). The Python side is `catalog_json(..., coder="swif")` in `media.py` and `ts.py`.
- **Limits**: k + m <= 256; keys below 65536; at most 255 objects per header and 65535 bytes per object, as before.
- Do not change the ISA-L paths or the existing ISA-L vectors (`git diff` on them must stay empty).

### 5.2 First-pass TypeScript, for reference only

`../ts-reference/fec-decoder/` (outside this repository, with its `node_modules` and `dist`):
new `src/tinymt.ts` and `src/swif.ts`; modified `src/decoder.ts` (dispatch on codec, independent-subset selection by rank), `encoder.ts` (`codec` argument), `wire.ts`, `catalog.ts`, `package.json` (test script); new `test/swif.test.ts` and modified `test/catalog.test.ts`, `encoder.test.ts`, `wire.test.ts`. Known state:

- 199 of 200 tests passed; the failing one is `SWIF encoder vectors: repair bytes match Python` (`swif.test.ts`): it passes raw objects of different lengths to `encode()` instead of symbols (`toSymbols(layoutBlock(sizes, symbol_size), objects)`).
- It changed the ISA-L decoder: the rank test per candidate made the ISA-L decode about 38 % slower at e = 57 (29 ms to 40 ms for k = 125). A separate SWIF code path would avoid that.
- `ts.py` and `catalog.ts` added a `codec` field to the ISA-L `x-fec` object in this first pass; the repository version no longer does, so the TypeScript catalog must not either.
- Python and this TypeScript agreed on 300 of 300 random blocks (decode decision and output), with arbitrary repair-key subsets. It is a starting point, not a deliverable.

### 5.3 Reference files

All under `web/fec-decoder/test/`, in the repository, untracked:

| File | Size | Produced by | Content |
|---|---|---|---|
| `swif-coefs-vectors.json` | 0.78 MB | `python scripts/fec_swif_vectors.py > ...` | `tinymt32_raw`: first 16 `generate_uint32` outputs for seeds 0, 1, 7, 255, 1000. `coefficients.cases`: `{key, k, coefficients[]}` for keys 0, 1, 2, 255, 1000 and k in {1, 2, 3, 10, 130, 256} (30 cases). `blocks`: 3 blocks with `objects`, `repair`, `repair_objects` (packed with index) |
| `swif-vectors.json` | 0.61 MB | `python scripts/fec_vectors.py --codec swif` | 4 blocks with objects, packed repair objects and decode `cases` (`missing_symbols` or `lost_objects`, `repair_available`, `expect` = `ok`/`fail`, including too few repair symbols and a non-trivial loss with all repairs), plus `wire` cases for codec 3 plain and INDEXED |
| `swif-encoder-vectors.json` | 0.70 MB | `python scripts/fec_encoder_vectors.py --codec swif` | 12 cases (`k`, `m`, `symbol_size`, `sizes`, `padding`, `objects`, `repair`, `packed`, `packed_indexed`), including k = 1, m = 0, k + m = 256, 255 objects, a 65535 B object |

The generators need the shim (`make -C native all`). The last two regenerate byte for byte. The
first does not: `native/golden/swif_coefs.json` now has 20 cases (keys 0 to
3, k up to 130) while the committed `swif-coefs-vectors.json` still holds the older 30-case set
(keys 0, 1, 2, 255, 1000 and k up to 256). The values agree where they overlap. The 30-case file
is the more useful one for a TinyMT32 port (it covers key 255, the largest key in use, and the
high bits of the seed), so keep it, or regenerate with a golden file that has those keys, rather
than regenerating blindly with the current golden file. There are no SWIF catalog vectors; the
ISA-L ones (`catalog-vectors.json`) are produced with `coder="isal"` and unchanged.

Other files to take, all in the repository: `native/golden/swif_coefs.json` (coefficients from
the C code), `native/fecmoq_swif.c` and `vendor/swif-codec/src/swif_prng.[ch]` and
`swif_coding_coefficients.c` (the reference to port), `src/fecmoq/codec.py` (`SwifCoder`,
`_swif_coeffs`), `src/fecmoq/wire.py`, `src/fecmoq/media.py` and `ts.py` (`catalog_json`).
Settings: `FECMOQ_CODER=swif` selects the coder on the publisher and the receiver, which must
agree (`relay_fec.py` has no `--coder` option); `FECMOQ_SWIF_LIB` points to a `libfecmoq_swif.so` elsewhere;
`FECMOQ_ENCODE` must stay `batch` for swif. `scripts/setup.sh`, `native/Makefile` and
`.gitignore` carry the build configuration.

### 5.4 Checks to run on the TypeScript side

1. Port TinyMT32 and match `tinymt32_raw` for all five seeds.
2. Match every `coefficients.cases` entry, and check the prefix property.
3. Encode every case of `swif-encoder-vectors.json` and compare `repair` and `packed` byte for byte.
4. Decode every case of `swif-vectors.json` and compare `ok`/`fail` with `expect`.
5. Decode Python-encoded blocks with random repair-key subsets, and encode in TypeScript for the Python side to decode (`SwifCoder.decode`), including the singular first-e subset.
6. Typecheck, and the ISA-L tests unchanged.
7. Then the SWIF versus Reed-Solomon runs on the moqx testbed. From the transfer tests here: use datagrams for source and repair if loss is to be real (streams are retransmitted by QUIC), disable UDP GSO on the relay when applying netem (a dropped GSO batch is one packet to netem, which lengthens bursts), and use one subscriber per netem run (a burst is shared by simultaneous subscribers).
