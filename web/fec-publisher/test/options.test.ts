// The publisher's command-line defaults and their checks.
//
//   node --test test/options.test.ts

import assert from "node:assert/strict";
import { test } from "node:test";
import { parseArgs } from "node:util";
import { fetchWindowBlocks } from "../src/history.ts";
import { coderError, fetchError, fetchOptions, pacingError, PUBLISHER_OPTIONS } from "../src/options.ts";
import { FETCH_SHARE, FETCH_WINDOW_S } from "../src/publisher.ts";

test("pacing is on by default, and 0 still turns it off", () => {
  const on = parseArgs({ args: [], options: PUBLISHER_OPTIONS }).values;
  assert.deepEqual([on["pace-source"], on["pace-repair"]], ["0.5", "0.4"]);
  const off = parseArgs({ args: ["--pace-source", "0", "--pace-repair", "0"], options: PUBLISHER_OPTIONS }).values;
  assert.deepEqual([Number(off["pace-source"]), Number(off["pace-repair"])], [0, 0]);
});

test("pacing: the source and the repair fractions must fit in one block period", () => {
  assert.equal(pacingError(0.5, 0.4), undefined);
  assert.equal(pacingError(0, 0), undefined);
  assert.equal(pacingError(0.99, 0), undefined);
  assert.match(pacingError(0.5, 0.5)!, /= 1: must be under 1/);
  assert.match(pacingError(0.6, 0.5)!, /must be under 1/);
  assert.match(pacingError(1, 0)!, /^--pace-source 1: /);
  assert.match(pacingError(0, -0.1)!, /^--pace-repair -0.1: /);
  assert.match(pacingError(Number("x"), 0)!, /^--pace-source NaN: /);
});

const parse = (args: string[]) => parseArgs({ args, options: PUBLISHER_OPTIONS, allowNegative: true }).values;

test("FETCH for src and the rungs: off by default, --serve-fetch and --no-serve-fetch; a 30 s window", () => {
  const d = parse([]);
  assert.deepEqual([d["serve-fetch"], Number(d["fetch-window"])], [false, FETCH_WINDOW_S]);
  assert.equal(FETCH_WINDOW_S, 30);
  assert.equal(parse(["--serve-fetch"])["serve-fetch"], true);
  assert.equal(parse(["--serve-fetch", "--no-serve-fetch"])["serve-fetch"], false);
});

test("--fetch-window in blocks: rounded half to even as Python's round(), at least one; it and --fetch-kbps finite and over 0", () => {
  const err = (windowS: number, kbps: number) => fetchError({ windowS, share: FETCH_SHARE, kbps });
  // relay_fec.py: window_blocks = max(1, round(fetch_window / gap)); Math.round would give 3
  assert.equal(fetchWindowBlocks(0.625, 0.25), 2);
  assert.equal(fetchWindowBlocks(0.875, 0.25), 4);
  assert.equal(fetchWindowBlocks(30, 0.2), 150);
  assert.equal(fetchWindowBlocks(0.1, 0.25), 1);
  assert.equal(err(30, 2000), undefined);
  assert.equal(err(0.01, 0.5), undefined);
  for (const w of [0, -1, Infinity, Number("x")]) assert.match(err(w, 2000)!, /^--fetch-window /);
  for (const k of [0, -5, Infinity, Number("x")]) assert.match(err(30, k)!, /^--fetch-kbps /);
});

test("--fetch-share: 0.15 by default, over 0 and at most 1, finite", () => {
  assert.equal(FETCH_SHARE, 0.15);
  assert.deepEqual(fetchOptions(parse([])), { windowS: 30, share: 0.15, kbps: undefined });
  assert.equal(fetchError(fetchOptions(parse([]))), undefined);
  for (const s of [1, 0.5, 1e-6]) assert.equal(fetchError({ windowS: 30, share: s }), undefined, String(s));
  for (const s of [0, -0.1, 1.01, Infinity, Number("x")]) {
    assert.match(fetchError({ windowS: 30, share: s })!, new RegExp(`^--fetch-share ${s}: `), String(s));
  }
  assert.match(fetchError(fetchOptions(parse(["--fetch-share", "1.5"])))!, /^--fetch-share 1.5: /);
});

test("--fetch-kbps, when given, overrides the share; the share is still checked", () => {
  assert.deepEqual(fetchOptions(parse(["--fetch-share", "0.3"])), { windowS: 30, share: 0.3, kbps: undefined });
  assert.deepEqual(fetchOptions(parse(["--fetch-kbps", "500"])), { windowS: 30, share: 0.15, kbps: 500 });
  assert.deepEqual(fetchOptions(parse(["--fetch-share", "0.3", "--fetch-kbps", "500"])), { windowS: 30, share: 0.3, kbps: 500 });
  assert.equal(fetchError(fetchOptions(parse(["--fetch-share", "0.3", "--fetch-kbps", "500"]))), undefined);
  assert.match(fetchError(fetchOptions(parse(["--fetch-kbps", "0"])))!, /^--fetch-kbps 0: /);
  assert.match(fetchError(fetchOptions(parse(["--fetch-share", "0", "--fetch-kbps", "500"])))!, /^--fetch-share 0: /);
});

test("--coder: Reed-Solomon (isal) by default, swif when asked", () => {
  assert.equal(parse([]).coder, "isal");
  assert.equal(parse(["--coder", "swif"]).coder, "swif");
});

test("--coder: only isal and swif are accepted", () => {
  assert.equal(coderError("isal"), undefined);
  assert.equal(coderError("swif"), undefined);
  for (const bad of ["zfec", "rs", "SWIF", "", "toString", "__proto__"]) assert.match(coderError(bad)!, /^--coder .*: isal \(Reed-Solomon\) or swif$/);
});
