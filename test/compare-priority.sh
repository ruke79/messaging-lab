#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Shows that a priority queue only reorders what is still in the queue.
#
# Both runs publish the same thing: a burst of ordinary orders, then five
# high value ones that carry priority 5. At prefetch 1 the broker holds the
# backlog and the high value orders overtake it. At a prefetch as large as the
# burst the consumer has already been handed everything, so there is nothing
# left to reorder and the high value orders come dead last.
#
# Needs the notify queue declared with x-max-priority, which means
# NOTIFY_MAX_PRIORITY above 0 in .env followed by `make reset-topology`.
#
#   ./test/compare-priority.sh
#   ORDERS=40 DELAY_MS=300 ./test/compare-priority.sh

set -eu

ORDERS=${ORDERS:-20}
VIP=${VIP:-5}
DELAY_MS=${DELAY_MS:-500}
COMPOSE="docker compose --env-file .env -f compose.yaml -f compose.scale.yaml"

if ! docker compose --env-file .env exec -T rabbitmq \
    rabbitmqctl list_queues name arguments 2>/dev/null | grep '^notify' | grep -q x-max-priority; then
    echo "the notify queue has no x-max-priority." >&2
    echo "set NOTIFY_MAX_PRIORITY=5 in .env, run make reset-topology, then try again." >&2
    exit 1
fi

run_case() {
    prefetch=$1

    echo
    echo "=== prefetch $prefetch, ${DELAY_MS}ms per notification ==="
    # One replica, recreated so the log starts empty and the order below is this
    # run's order rather than every run's.
    PREFETCH_COUNT="$prefetch" PROCESSING_DELAY_MS="$DELAY_MS" CONSUMER_REPLICAS=1 \
        $COMPOSE up --detach --force-recreate --no-build notify >/dev/null 2>&1

    waited=0
    while [ "$($COMPOSE logs notify 2>/dev/null | grep -c 'Consuming notify')" -lt 1 ]; do
        sleep 2
        waited=$((waited + 2))
        [ "$waited" -gt 60 ] && { echo "notify did not start" >&2; return 1; }
    done

    # A backlog left by an earlier run would be consumed as part of this one, and
    # the order below would be the two runs mixed together.
    docker compose --env-file .env exec -T rabbitmq rabbitmqctl purge_queue notify >/dev/null 2>&1

    N=$ORDERS make burst >/dev/null 2>&1
    i=0
    while [ "$i" -lt "$VIP" ]; do
        i=$((i + 1))
        curl -sS -o /dev/null -X POST localhost:8080/orders \
            -H 'Content-Type: application/json' \
            -d "{\"customerId\":\"vip-$i\",\"amountUnits\":9000}"
    done

    total=$((ORDERS + VIP))
    started=$(date +%s)
    while [ "$($COMPOSE logs notify 2>/dev/null | grep -c notifying)" -lt "$total" ]; do
        [ "$(( $(date +%s) - started ))" -gt 300 ] && { echo "not everything was notified" >&2; break; }
        sleep 2
    done

    echo "order of delivery:"
    $COMPOSE logs notify 2>/dev/null | grep notifying \
        | sed -E 's/.* customer ([A-Za-z0-9-]+) about.*/\1/' | tr '\n' ' '
    echo
    echo "high value handled at position(s):"
    $COMPOSE logs notify 2>/dev/null | grep notifying \
        | sed -E 's/.* customer ([A-Za-z0-9-]+) about.*/\1/' | grep -n '^vip-' \
        | cut -d: -f1 | tr '\n' ' '
    echo
}

run_case 1
run_case $((ORDERS + VIP))

echo
echo "At prefetch 1 the high value orders should sit near the front. At prefetch"
echo "$((ORDERS + VIP)) they should be at the very back: priority decides what leaves the queue"
echo "next, and a large prefetch means the queue is already empty."
