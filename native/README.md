# SWIF shim

A small C library, `libfecmoq_swif.so`, that wraps the random linear code of swif-codec for the
Python backend (`src/fecmoq/codec.py`, loaded by `src/fecmoq/_swif.py` with ctypes). Optional:
without it the `swif` coder reports how to build it and everything else works.

## Build and test

```bash
make -C native all      # libfecmoq_swif.so; needs a C compiler
make -C native test     # C tests under AddressSanitizer and UBSan, leak detection on
```

`vendor/swif-codec/` is a git submodule of
[irtf-nwcrg/swif-codec](https://github.com/irtf-nwcrg/swif-codec), pinned to commit `5d86635`
(`git submodule update --init vendor/swif-codec`, or clone with `--recursive`). The sources are
unmodified; the licence is `LICENCE.txt` in the submodule (Simplified BSD, see `NOTICE`). Four of
the files under `src/` are compiled (`swif_api.c`, `swif_prng.c`,
`swif_coding_coefficients.c`, `swif_symbol.c`); `swif_api.c` includes `swif_rlc_api.c`. The
Makefile prints compiler warnings from the swif-codec sources; they are upstream's.

`_swif.py` looks for the library in `FECMOQ_SWIF_LIB`, then next to the package, then in
`native/`, then through `ctypes.util.find_library`.

## Interface

All functions return 0 on success and a negative code on invalid arguments; arguments are
checked before swif-codec is called, because a failed `assert` inside it would end the process.
Limits: 1 <= k, k + m <= 256 (in decode, k + number of repair symbols), symbol size >= 1,
repair keys below 65536.

- `fecmoq_swif_coefs(k, m, out)`: `out[j*k + i]` is the coefficient of source column i in repair
  symbol j (TinyMT32 seeded with j, dense, never zero).
- `fecmoq_swif_encode(k, m, n, src, out)`: the m repair symbols of k source symbols of n bytes.
- `fecmoq_swif_decode(k, n, present_mask, src, n_repair, repair_keys, repair, out, recovered_mask)`:
  recovers the missing source symbols from any subset of the repair symbols it is given, picking
  an independent subset by Gaussian elimination. It is all or nothing: if the repair symbols do
  not determine every missing symbol (too few, or a singular system), it returns 0 with
  `recovered_mask` all zero, and the caller treats that as "not yet".

The shim does its own elimination for decoding and uses swif-codec for the coefficients and the
GF(2^8) tables; swif-codec's incremental decoder is exercised separately in `test_shim.c`.

## Reference data

`golden/swif_coefs.json` holds coefficients for keys 0, 1, 2, 255 and 1000 and several k. It was
produced by the code it tests, so it is a snapshot of swif-codec's behaviour, not an independent
reference. `make test` compares against it and never rewrites it; to regenerate it on purpose:
`./test_shim --write-golden golden/swif_coefs.json`. A port of the generator to another language
(TinyMT32, seed = key) can be checked against it and against `web/fec-decoder/test/swif-*.json`.
