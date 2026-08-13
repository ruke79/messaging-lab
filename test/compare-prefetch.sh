#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Shows what prefetch costs when consumers are not equally fast.
#
# The tempting story — a high prefetch lets one consumer grab the whole queue —
# is wrong. The broker rounds robin between every consumer that still has credit,
# so a group of identical consumers splits a burst evenly at any prefetch value.
#
# The real cost appears when one consumer is slower than the others. Prefetched
# messages are already committed to that consumer: they sit in its buffer and
# cannot be handed to a peer that has gone idle. So this runs three fast
# consumers plus one slow one and compares the wall clock.
#
#   ./test/compare-prefetch.sh
#   ORDERS=60 FAST_MS=50 SLOW_MS=1000 ./test/compare-prefetch.sh

set -eu

ORDERS=${ORDERS:-60}
FAST_MS=${FAST_MS:-50}
SLOW_MS=${SLOW_MS:-1000}
REPLICAS=${REPLICAS:-3}
COMPOSE="docker compose --env-file .env -f compose.yaml -f compose.scale.yaml -f compose.straggler.yaml"

psql() {
    docker compose --env-file .env exec -T orders-db \
        psql -qtA -U orders -d orders -c "$1" 2>/dev/null | tr -d ' \r'
}

run_case() {
    prefetch=$1

    echo
    echo "=== prefetch $prefetch: $REPLICAS consumers at ${FAST_MS}ms, one at ${SLOW_MS}ms ==="
    PREFETCH_COUNT="$prefetch" PROCESSING_DELAY_MS="$FAST_MS" STRAGGLER_DELAY_MS="$SLOW_MS" \
        CONSUMER_REPLICAS="$REPLICAS" \
        $COMPOSE up --detach --force-recreate --no-build accounting straggler >/dev/null 2>&1

    # Every consumer has to be attached before the burst, otherwise a late one looks
    # idle for reasons that have nothing to do with prefetch.
    want=$((REPLICAS + 1))
    waited=0
    while [ "$($COMPOSE logs accounting straggler 2>/dev/null | grep -c 'consuming accounting')" -lt "$want" ]; do
        sleep 2
        waited=$((waited + 2))
        [ "$waited" -gt 120 ] && { echo "consumers did not all start" >&2; return 1; }
    done

    before=$(psql "select count(*) from accounting_entry;")
    N=$ORDERS make burst >/dev/null 2>&1

    started=$(date +%s)
    while :; do
        now=$(psql "select count(*) from accounting_entry;")
        [ "$((now - before))" -ge "$ORDERS" ] && break
        [ "$(( $(date +%s) - started ))" -gt 300 ] && { echo "orders did not all land" >&2; break; }
        sleep 1
    done
    elapsed=$(( $(date +%s) - started ))

    echo "wall clock: ${elapsed}s"
    echo "orders handled by the slow consumer:"
    docker logs straggler 2>&1 | grep -c 'recorded order' | sed 's/^/  /'
}

run_case 1
run_case "$ORDERS"

echo
echo "Both runs do the same work. At prefetch 1 the slow consumer is handed the"
echo "next order only when it is free, so it takes a handful and the fast ones"
echo "absorb the rest. At prefetch $ORDERS it is handed its share up front and the"
echo "burst cannot finish until it has worked through all of them alone."
