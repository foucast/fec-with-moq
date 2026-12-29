# tests

Run with `python -m pytest tests/ -q` from the repository root. Tests that need the optional zfec coder skip when it isn't installed.

Some media-path tests need two local mp4 fixtures:

- `FECMOQ_TEST_MP4`: GOP-12 clip for `tests/test_media_fec.py`
- `FECMOQ_TEST_MP4_GOP`: GOP-120 clip for multi-block-group checks

Generate both with:

```bash
bash tests/make_test_mp4.sh
```

Then run:

```bash
export FECMOQ_TEST_MP4=tests/fixtures/gop12.mp4
export FECMOQ_TEST_MP4_GOP=tests/fixtures/gop120.mp4
python -m pytest tests/test_media_fec.py -q
```

| File | What it checks |
|---|---|
| `test_roundtrip.py` | Lose whole source objects, reconstruct them from repair |
| `test_codec_backends.py` | The coder properties the protection ladder relies on: any k of k + m symbols decode, repair symbols don't depend on how many were made |
| `test_block_schedule.py` | The block schedule: incremental encoding equals a batch encode, and repair waits for its source |
| `test_media_fec.py` | Real-media blocks survive the symbol path |
| `test_media_timeline.py` | Blocks cut the media timeline independently of frame types |
| `test_fetch_objects.py` | Repair by FETCH, the publisher's side |
| `test_fetch_server.py` | FETCH answered by the publisher |
| `test_aiomoqt_compat.py` | The aiomoqt internals this code hooks into still have the shape it expects |
| `test_three_track_catalog.py` | The three-track catalog: plain track, FEC source and repair tracks, packagingMetadata |
| `test_ts.py` | MPEG-TS: objects and groups, PAT/PMT copies, reassembly with loss, FEC and FETCH, the publisher's session watchdog |
| `test_arrivals.py` | The subscriber's arrival records read back as they were written |

`e2e/catalog-fetch.sh` is the end-to-end check of the catalog FETCH against both publishers, through moqx in Docker; see "Tests and CI" in the top-level README.
