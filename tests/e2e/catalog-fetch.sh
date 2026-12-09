#!/usr/bin/env bash
# The catalog FETCH, end to end, against each publisher in turn, through a local moqx with its cache
# off. A first subscriber holds the catalog, so moqx answers a late joiner's SUBSCRIBE from its own
# subscription and the publisher starts no new catalog group (--catalog-interval 60). The late
# joiner, `subscribe-check --catalog-fetch`, then gets the catalog only from the publisher's answer
# to its FETCH, which moqx sends on as a standalone FETCH.
#
# Needs docker, openssl, the venv of scripts/setup.sh and `npm ci` in web/fec-publisher.
# usage: tests/e2e/catalog-fetch.sh OUT_DIR   (logs and outputs; the relay on 127.0.0.1:$PORT, 4433 by default)
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT=$(mkdir -p "$1" && cd "$1" && pwd)
PORT=${PORT:-4433}
MOQX_IMAGE=${MOQX_IMAGE:-ghcr.io/openmoq/moqx@sha256:65d164c4fe48536189289cdb1170fa4705777733e8362e3f2579d5abd87c5fa1}  # 68fb30e
MOQX=fec-e2e-moqx-$$
URL=https://127.0.0.1:$PORT/moq-relay
CLIP=$PWD/tests/e2e/clip.mp4   # AV1 320x180, 120 frames, a key frame every 12

mkdir -p "$OUT/certs"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 10 -subj /CN=localhost \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -keyout "$OUT/certs/key.pem" -out "$OUT/certs/cert.pem" 2>/dev/null
chmod 755 "$OUT/certs"; chmod 644 "$OUT/certs/key.pem"
HASH=$(openssl x509 -in "$OUT/certs/cert.pem" -outform der | sha256sum | cut -d' ' -f1)

trap '{ kill $(jobs -p) 2>/dev/null; docker logs $MOQX > "$OUT/moqx.log" 2>&1; docker rm -f $MOQX > /dev/null 2>&1; } || true' EXIT
docker create --name $MOQX -p 127.0.0.1:$PORT:4433/udp -e MOQX_CERT=/certs/cert.pem -e MOQX_KEY=/certs/key.pem \
  -e MOQX_PICO_ENABLE=false -e MOQX_CACHE=false "$MOQX_IMAGE" > /dev/null
docker cp "$OUT/certs" $MOQX:/certs   # a copy, not a bind mount, so OUT can be anywhere
docker start $MOQX > /dev/null
sleep 2

wait_for() {  # FILE PATTERN: up to 30 s
  for _ in $(seq 60); do grep -q "$2" "$1" 2>/dev/null && return; sleep 0.5; done
  echo "timed out waiting for '$2' in $1"; return 1
}
sub() {  # NS ARGS...
  node web/fec-publisher/scripts/subscribe-check.ts --url $URL --hash $HASH --ns "$1" --media "$CLIP" --take 3 "${@:2}"
}
check() {  # NAME PUBLISHER_PID NS
  local first=0 late=0
  sub "$3" --secs 30 > "$OUT/$1-first.json" 2> "$OUT/$1-first.log" &
  local first_pid=$!
  sleep 8
  sub "$3" --secs 10 --catalog-fetch > "$OUT/$1-late.json" 2> "$OUT/$1-late.log" || late=$?
  wait $first_pid || first=$?
  kill "$2"; wait "$2" || true
  echo "$1: first subscriber exit $first, late joiner (--catalog-fetch) exit $late"
  [ $first = 0 ] && [ $late = 0 ]
}

status=0
NS=e2e-ts-$RANDOM
node web/fec-publisher/src/cli.ts --url $URL --hash $HASH --ns $NS --media "$CLIP" --catalog-interval 60 \
  --secs 120 > "$OUT/ts-publisher.log" 2>&1 &
pid=$!
wait_for "$OUT/ts-publisher.log" ANNOUNCED
check ts $pid $NS || status=1

NS=e2e-py-$RANDOM
touch "$OUT/gate"
.venv/bin/python scripts/relay_fec.py pub --relay moqt://127.0.0.1:$PORT/moq-relay --insecure --ns $NS \
  --media "$CLIP" --source-mapping datagram --catalog-interval 60 --blocks 600 --gate-file "$OUT/gate" \
  --out "$OUT/py-results" > "$OUT/py-publisher.log" 2>&1 &
pid=$!
wait_for "$OUT/py-publisher.log" GATE-OPEN
check py $pid $NS || status=1

exit $status
