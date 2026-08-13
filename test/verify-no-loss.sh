#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Places orders while the broker is restarted underneath, then checks that every
# order that was accepted eventually reached accounting.
#
# This is the property the outbox exists for: the HTTP request only commits to the
# database, so a broker that is down delays publishing instead of losing it.
#
#   ./test/verify-no-loss.sh
#   ORDERS=200 ./test/verify-no-loss.sh
#   RESTART_BROKER=false ./test/verify-no-loss.sh

set -eu

ORDERS=${ORDERS:-100}
RESTART_BROKER=${RESTART_BROKER:-true}
PRODUCER=${PRODUCER:-http://localhost:8080}
SETTLE_TIMEOUT=${SETTLE_TIMEOUT:-180}

psql() {
    docker compose --env-file .env exec -T orders-db \
        psql -qtA -U orders -d orders -c "$1" 2>/dev/null | tr -d ' \r'
}

echo "orders to place: $ORDERS"
echo "restart broker:  $RESTART_BROKER"

before_orders=$(psql "select count(*) from orders;")
before_entries=$(psql "select count(*) from accounting_entry;")
echo "starting from $before_orders orders and $before_entries accounting entries"

echo
echo "--- placing orders ---"
accepted=0
i=0
while [ "$i" -lt "$ORDERS" ]; do
    i=$((i + 1))
    if curl -sS -o /dev/null -X POST "$PRODUCER/orders" \
        -H 'Content-Type: application/json' \
        -d "{\"customerId\":\"load-$i\",\"amountUnits\":$((i * 7)),\"currency\":\"USD\"}"; then
        accepted=$((accepted + 1))
    else
        echo "request $i was refused" >&2
    fi

    # Take the broker away in the middle, while requests keep arriving.
    if [ "$RESTART_BROKER" = "true" ] && [ "$i" -eq $((ORDERS / 2)) ]; then
        echo
        echo "stopping the broker after $i orders"
        docker compose --env-file .env stop rabbitmq >/dev/null 2>&1
        echo "restarting the broker"
        docker compose --env-file .env start rabbitmq >/dev/null 2>&1
        echo
    fi
done
echo "accepted: $accepted of $ORDERS"

echo
echo "--- waiting for the outbox to drain ---"
waited=0
while [ "$waited" -lt "$SETTLE_TIMEOUT" ]; do
    pending=$(psql "select count(*) from outbox where published_at is null;")
    entries=$(psql "select count(*) from accounting_entry;")
    if [ "${pending:-1}" = "0" ] && [ "$((entries - before_entries))" -ge "$accepted" ]; then
        break
    fi
    printf '\rpending in outbox: %-6s accounting entries: %-6s' "$pending" "$entries"
    sleep 5
    waited=$((waited + 5))
done
echo

after_orders=$(psql "select count(*) from orders;")
after_entries=$(psql "select count(*) from accounting_entry;")
pending=$(psql "select count(*) from outbox where published_at is null;")
recorded=$((after_orders - before_orders))
persisted=$((after_entries - before_entries))

echo
echo "recorded in the database: $recorded"
echo "still unpublished:        $pending"
echo "persisted by accounting:  $persisted"

echo
if [ "$recorded" -ne "$accepted" ]; then
    echo "FAIL: $accepted requests were accepted but $recorded orders were recorded"
    exit 1
fi
if [ "$persisted" -lt "$recorded" ]; then
    echo "FAIL: $((recorded - persisted)) recorded orders never reached accounting"
    exit 1
fi
echo "PASS: all $recorded accepted orders reached accounting across a broker restart"
