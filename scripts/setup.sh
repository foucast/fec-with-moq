#!/usr/bin/env bash
# One-shot dev setup. Safe to re-run.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f vendor/aiomoqt/pyproject.toml ]; then
  echo "vendor/aiomoqt is empty -- run: git submodule update --init --recursive"
  exit 1
fi

# The default coder (ISA-L) needs the system library.
if ! ldconfig -p 2>/dev/null | grep libisal >/dev/null; then
  echo "ISA-L not found: sudo apt install libisal-dev"
  exit 1
fi

python3 -m venv .venv
. .venv/bin/activate
pip install -q --upgrade pip

# Editable so edits under vendor/aiomoqt take effect without reinstalling.
# certifi and sortedcontainers come from PyPI as its dependencies. aiopquic is pinned to the
# release this code is tested with: 0.8.0rc3, the first with per-connection congestion
# control (aiomoqt 0.15.0rc3 requires >= 0.8.0rc3).
pip install -e "./vendor/aiomoqt[test,examples]" "aiopquic==0.8.0rc3"
pip install -e ".[dev]"

if [ -d vendor/swif-codec/src ]; then
  echo "Building optional SWIF shim..."
  if ! make -C native all; then
    echo "SWIF shim build failed; continuing without SWIF backend."
    echo "You can rebuild it later with: make -C native all"
  fi
else
  echo "SWIF shim not built (vendor/swif-codec missing). To enable it later:"
  echo "  mkdir -p vendor/swif-codec && cp -a ../swif-codec/src vendor/swif-codec/ && cp -a ../swif-codec/LICENCE.txt vendor/swif-codec/"
  echo "  make -C native all"
fi

echo
echo "Ready. Activate with: . .venv/bin/activate"
echo "Smoke test (no relay needed):"
echo "  python -m aiomoqt.tools.loopback_bench -s 4096 -P 4 -t 20"
