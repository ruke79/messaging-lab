#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# The same events in a queue and in a stream, and what each one can still tell you
# afterwards.
#
# Every order published here is routed twice: into the accounting queue, which is
# consumed, and into orders.stream, which is not. Once accounting has done its work the
# queue is empty and the orders are gone from it -- there is nothing left to read, at
# any offset, ever. The stream holds the same records and will hand them to anybody who
# asks, from wherever they ask.
#
#   ./test/compare-stream.sh
#   ORDERS=50 ./test/compare-stream.sh

set -eu

ORDERS=${ORDERS:-20}
COMPOSE="docker compose --env-file .env"
[ -n "${COMPOSE_EXTRA:-}" ] && COMPOSE="$COMPOSE $COMPOSE_EXTRA"

rabbit() { $COMPOSE exec -T rabbitmq "$@"; }
producer() { $COMPOSE exec -T producer /usr/src/app/producer "$@"; }

depth() {
    rabbit rabbitmqctl -q list_queues name messages 2>/dev/null \
        | awk -v q="$1" '$1==q{print $2+0; found=1} END{if(!found) print 0}'
}

rabbit rabbitmqctl -q list_queues name type 2>/dev/null | grep -q '^orders.stream' || {
    echo "orders.stream does not exist; run make reset-topology so the producer declares it" >&2
    exit 1
}

echo "=== before ==="
printf '  accounting queue %s\n  orders.stream    %s\n' "$(depth accounting)" "$(depth orders.stream)"

echo
echo "=== placing $ORDERS orders ==="
i=0
while [ "$i" -lt "$ORDERS" ]; do
    i=$((i + 1))
    curl -sS -o /dev/null -X POST localhost:8080/orders \
        -H 'Content-Type: application/json' \
        -d "{\"customerId\":\"stream-$i\",\"amountUnits\":$i}"
done

# Wait for accounting to drain its queue, which is what makes the contrast: the same
# records are consumed on one side and untouched on the other.
waited=0
while [ "$(depth accounting)" -gt 0 ]; do
    sleep 2
    waited=$((waited + 2))
    [ "$waited" -gt 120 ] && { echo "accounting did not drain" >&2; break; }
done

echo
echo "=== after accounting has consumed everything ==="
printf '  accounting queue %s   <- consuming emptied it\n' "$(depth accounting)"
printf '  orders.stream    %s   <- consuming did not touch it\n' "$(depth orders.stream)"

echo
echo "=== the queue cannot be re-read; the stream can, from anywhere ==="
echo "--- from the beginning ---"
producer replay -from first -count 3 -timeout 10s
echo "--- from an offset ---"
producer replay -from 2 -count 3 -timeout 10s
echo "--- from one minute ago ---"
producer replay -from 1m -count 3 -timeout 10s
echo "--- and again from the beginning, undisturbed by any of that ---"
producer replay -from first -count 3 -timeout 10s

echo
echo "=== a stream consumer must set a prefetch ==="
# A queue consumer without one is merely unwise. A stream consumer without one is
# refused, because a stream never removes anything and so cannot guess a window.
producer replay -from first -count 1 -timeout 10s -no-prefetch 2>&1 | tail -2 || true

echo
producer stream-info
