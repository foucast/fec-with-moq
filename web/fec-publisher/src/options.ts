// The publisher's command-line options (src/cli.ts). Pacing is on by default: back to back, FAILS
// loses datagrams at a realistic bitrate (README, "Pacing"). FETCH for src and the rungs is off by
// default until a fetched copy can carry the Datagram flag (README, "FETCH for src and the rungs").

import { FETCH_KBPS, FETCH_WINDOW_S } from "./publisher.ts";

export const PUBLISHER_OPTIONS = {
  url: { type: "string" }, hash: { type: "string" }, ns: { type: "string" }, media: { type: "string" },
  objects: { type: "string", default: "12" }, gap: { type: "string", default: "0.2" },
  "gop-frames": { type: "string" }, rungs: { type: "string", default: "0.15,0.15,0.15" },
  "drop-src": { type: "string", default: "0" }, seed: { type: "string", default: "7" },
  secs: { type: "string" }, "catalog-interval": { type: "string", default: "2" },
  "plain-track": { type: "string", default: "video" },
  "pace-source": { type: "string", default: "0.5" }, "pace-repair": { type: "string", default: "0.4" },
  "serve-fetch": { type: "boolean", default: false }, "fetch-window": { type: "string", default: String(FETCH_WINDOW_S) },
  "fetch-kbps": { type: "string", default: String(FETCH_KBPS) },
} as const;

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

/** Why --fetch-window / --fetch-kbps can't be used, or undefined: each a finite number over 0. */
export function fetchError(windowS: number, kbps: number): string | undefined {
  for (const [name, v, what] of [["--fetch-window", windowS, "seconds"], ["--fetch-kbps", kbps, "kbit/s"]] as const) {
    if (!Number.isFinite(v) || v <= 0) return `${name} ${v}: ${what}, a finite number over 0`;
  }
}
