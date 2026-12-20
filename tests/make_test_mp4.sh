#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
out_dir="$root/tests/fixtures"
mkdir -p "$out_dir"

if ! command -v ffmpeg >/dev/null 2>&1; then
  echo "ffmpeg not found; cannot generate mp4 fixtures" >&2
  exit 1
fi

# GOP-12 fixture for tests/test_media_fec.py
ffmpeg -hide_banner -loglevel error -y \
  -f lavfi -i "testsrc=size=640x360:rate=60:duration=4" \
  -c:v libx264 -preset veryfast -pix_fmt yuv420p \
  -g 12 -keyint_min 12 -sc_threshold 0 \
  "$out_dir/gop12.mp4"

# GOP-120 fixture for multi-block-group tests.
ffmpeg -hide_banner -loglevel error -y \
  -f lavfi -i "testsrc=size=640x360:rate=60:duration=8" \
  -c:v libx264 -preset veryfast -pix_fmt yuv420p \
  -g 120 -keyint_min 120 -sc_threshold 0 \
  "$out_dir/gop120.mp4"

echo "Generated:"
echo "  $out_dir/gop12.mp4"
echo "  $out_dir/gop120.mp4"
