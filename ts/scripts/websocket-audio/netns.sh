#!/usr/bin/env bash
# The shaped link for the bench's WS_AUDIO_NETNS mode (bench.run.ts): a network namespace at the far end of a veth
# pair, so the publisher's TCP connection crosses a real qdisc and the kernel's own congestion control and buffers
# apply, as on a real uplink. Needs sudo; changes nothing outside the namespace and the veth pair it creates.
#
#   netns.sh up                         create namespace wsbench and veth wsb0 (10.229.0.1) / wsb1 (10.229.0.2)
#   netns.sh shape RATE_KBPS QUEUE_MS DELAY_MS
#                                       host to namespace: netem delay, then a token bucket at RATE with a queue of
#                                       QUEUE_MS at that rate; namespace to host: the same delay, no rate limit. The
#                                       publisher's bytes cross both (to forward.mjs and back), so its TCP round trip
#                                       and its delay to the relay are each 2 x DELAY_MS
#   netns.sh down                       remove both
set -euo pipefail
NS=${WS_AUDIO_NETNS:-wsbench}
HOST_IF=wsb0
NS_IF=wsb1

case "${1:-}" in
  up)
    sudo ip netns add "$NS"
    sudo ip link add "$HOST_IF" type veth peer name "$NS_IF"
    sudo ip link set "$NS_IF" netns "$NS"
    sudo ip addr add 10.229.0.1/24 dev "$HOST_IF"
    sudo ip link set "$HOST_IF" up
    sudo ip netns exec "$NS" ip addr add 10.229.0.2/24 dev "$NS_IF"
    sudo ip netns exec "$NS" ip link set "$NS_IF" up
    sudo ip netns exec "$NS" ip link set lo up
    # Segmentation offloads would hand the qdisc 64 kB super-packets, which a token bucket of a few kB mishandles.
    sudo ethtool -K "$HOST_IF" tso off gso off gro off > /dev/null
    sudo ip netns exec "$NS" ethtool -K "$NS_IF" tso off gso off gro off > /dev/null
    ;;
  shape)
    rate=$2 queue_ms=$3 delay=$4
    limit=$(( rate * 125 * queue_ms / 1000 ))
    (( limit < 3000 )) && limit=3000
    sudo tc qdisc replace dev "$HOST_IF" root handle 1: netem delay "${delay}ms" limit 100000
    sudo tc qdisc replace dev "$HOST_IF" parent 1:1 handle 10: tbf rate "${rate}kbit" burst 3000 limit "$limit"
    sudo ip netns exec "$NS" tc qdisc replace dev "$NS_IF" root netem delay "${delay}ms" limit 100000
    ;;
  down)
    sudo ip netns del "$NS" 2> /dev/null || true
    sudo ip link del "$HOST_IF" 2> /dev/null || true
    ;;
  *)
    echo "usage: $0 up | shape RATE_KBPS QUEUE_MS DELAY_MS | down" >&2
    exit 2
    ;;
esac
