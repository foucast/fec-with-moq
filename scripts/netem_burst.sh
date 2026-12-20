#!/usr/bin/env bash
# Burst loss on the relay's egress, with tc netem, without root on the host.
#
#   scripts/netem_burst.sh up    <relay-container> <loss_percent> <mean_burst>   # e.g. moqx-fec-1 2 3
#   scripts/netem_burst.sh stats <relay-container>                                # sent / dropped
#   scripts/netem_burst.sh down  <relay-container>
#
# netem runs in the relay container's network namespace, from a sidecar container with
# NET_ADMIN (so nothing changes on the host; docker access is enough). A qdisc on the relay's
# eth0 root drops what the relay sends, to each subscriber independently, and the ACKs and
# control going back to the publisher (see web/fec-publisher/README.md, "Under real loss").
#
# Loss model: Gilbert-Elliott, `netem loss gemodel p r 100 0`. The bad state loses every packet,
# the good state none. r is the probability of leaving the bad state, so the mean burst is
# 1/r packets; the mean loss is p / (p + r), hence  p = L r / (1 - L).  Two datagrams in a row
# is "mean burst 2" (r = 50 %), three is "mean burst 3" (r = 33.3 %).
#
# NETEM_SEED=N adds `seed N` (needs a recent iproute2) so a run can be repeated.
# moqx sends with UDP GSO by default and netem drops a whole GSO batch as one packet; with
# GSO on, the observed bursts are longer than 1/r packets. scripts/run_netem_scenario.py
# measures the observed loss and burst length, and a scenario whose numbers do not match the
# target is not a result.
set -euo pipefail

cmd=${1:-}; relay=${2:-}
[ -n "$cmd" ] && [ -n "$relay" ] || { sed -n 2,6p "$0"; exit 2; }
tc_name="$relay-tc"
IF=${NETEM_IF:-eth0}

sidecar() {
  if ! docker ps --format '{{.Names}}' | grep -qx "$tc_name"; then
    docker run -d --rm --name "$tc_name" --network "container:$relay" --cap-add NET_ADMIN alpine:3 sleep infinity >/dev/null
    docker exec "$tc_name" apk add -q iproute2 >/dev/null
  fi
}

case "$cmd" in
  up)
    loss=${3:?loss percent}; burst=${4:?mean burst in packets}
    read -r p r < <(python3 - "$loss" "$burst" <<'PY'
import sys
L = float(sys.argv[1]) / 100
B = float(sys.argv[2])
assert 0 < L < 1 and B >= 1
r = 1 / B
p = L * r / (1 - L)
print(f"{100 * p:.4f}% {100 * r:.4f}%")
PY
    )
    sidecar
    docker exec "$tc_name" tc qdisc del dev "$IF" root 2>/dev/null || true
    seed=""; [ -n "${NETEM_SEED:-}" ] && seed="seed $NETEM_SEED"
    echo "netem on $relay/$IF: loss gemodel $p $r 100% 0% (target loss ${loss}%, mean burst $burst) $seed"
    docker exec "$tc_name" tc qdisc add dev "$IF" root netem loss gemodel "$p" "$r" 100% 0% $seed
    ;;
  stats)
    docker exec "$tc_name" tc -s qdisc show dev "$IF"
    ;;
  down)
    docker exec "$tc_name" tc qdisc del dev "$IF" root 2>/dev/null || true
    docker rm -f "$tc_name" >/dev/null 2>&1 || true
    ;;
  *) sed -n 2,6p "$0"; exit 2 ;;
esac
