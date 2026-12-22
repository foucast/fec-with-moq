// The publisher's command-line options (src/cli.ts). Pacing is on by default: back to back, FAILS
// loses datagrams at a realistic bitrate (README, "Pacing"). FETCH for src and the rungs is off by
// default until a fetched copy can carry the Datagram flag (README, "FETCH for src and the rungs").

import { FETCH_SHARE, FETCH_WINDOW_S } from "./publisher.ts";

import { FEC_CODERS } from "fec-decoder/src/catalog.ts";

export const PUBLISHER_OPTIONS = {
  url: { type: "string" }, hash: { type: "string" }, ns: { type: "string" }, media: { type: "string" },
  objects: { type: "string", default: "12" }, gap: { type: "string", default: "0.2" },
  "gop-frames": { type: "string" }, rungs: { type: "string", default: "0.15,0.15,0.15" },
  "drop-src": { type: "string", default: "0" }, seed: { type: "string", default: "7" },
  secs: { type: "string" }, "catalog-interval": { type: "string", default: "2" },
  "plain-track": { type: "string", default: "video" },
  "pace-source": { type: "string", default: "0.5" }, "pace-repair": { type: "string", default: "0.4" },
  "serve-fetch": { type: "boolean", default: false }, "fetch-window": { type: "string", default: String(FETCH_WINDOW_S) },
  "fetch-share": { type: "string", default: String(FETCH_SHARE) }, "fetch-kbps": { type: "string" },
  coder: { type: "string", default: "isal" },
} as const;

/** Why --coder can't be used, or undefined: isal (Reed-Solomon) or swif. */
export function coderError(name: string): string | undefined {
  if (!Object.hasOwn(FEC_CODERS, name)) return `--coder ${name}: isal (Reed-Solomon) or swif`;
}

/**
 * Why --pace-source / --pace-repair can't be used, or undefined. Each is a fraction of the block period
 * in [0, 1); together under 1, so a block's source and its slowest rung's repair fit in one period.
 */
export function pacingError(source: number, repair: number): string | undefined {
  for (const [name, v] of [["--pace-source", source], ["--pace-repair", repair]] as const) {
    if (!Number.isFinite(v) || v < 0 || v >= 1) return `${name} ${v}: a fraction of the block period, at least 0 and under 1`;
  }
  if (source + repair >= 1) return `--pace-source ${source} + --pace-repair ${repair} = ${source + repair}: must be under 1`;
}

/**
 * --fetch-window, --fetch-share and --fetch-kbps as numbers. kbps is undefined unless --fetch-kbps was given;
 * when it was, it overrides the share.
 */
export function fetchOptions(a: { "fetch-window": string; "fetch-share": string; "fetch-kbps"?: string }):
  { windowS: number; share: number; kbps?: number } {
  return { windowS: Number(a["fetch-window"]), share: Number(a["fetch-share"]),
    kbps: a["fetch-kbps"] === undefined ? undefined : Number(a["fetch-kbps"]) };
}

/**
 * Why --fetch-window / --fetch-share / --fetch-kbps can't be used, or undefined: the window and the kbit/s
 * (when given) each a finite number over 0, the share over 0 and at most 1.
 */
export function fetchError(o: { windowS: number; share: number; kbps?: number }): string | undefined {
  const { windowS, share, kbps } = o;
  if (!Number.isFinite(windowS) || windowS <= 0) return `--fetch-window ${windowS}: seconds, a finite number over 0`;
  if (!Number.isFinite(share) || share <= 0 || share > 1) {
    return `--fetch-share ${share}: a share of the live payload rate of src and the rungs, over 0 and at most 1`;
  }
  if (kbps !== undefined && (!Number.isFinite(kbps) || kbps <= 0)) return `--fetch-kbps ${kbps}: kbit/s, a finite number over 0`;
}
