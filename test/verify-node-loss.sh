#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Stops a broker node in the middle of a run and checks that nothing was lost.
#
# The node stopped is the one leading the queues, not a follower, because that is
# the case that has to work: a follower going away is invisible, while a leader
# going away means a Raft election and a client that has to find another node.
#
#   ./test/verify-node-loss.sh
#   ORDERS=200 NODE=rabbitmq2 ./test/verify-node-loss.sh
#
# Needs the cluster up: make start-cluster

set -eu

ORDERS=${ORDERS:-100}
NODE=${NODE:-}
COMPOSE="docker compose --env-file .env -f compose.yaml -f compose.scale.yaml -f compose.cluster.yaml"

psql() {
    docker compose --env-file .env exec -T orders-db \
        psql -qtA -U orders -d orders -c "$1" 2>/dev/null | tr -d ' \r'
}

# Any node that is still up, so rabbitmqctl keeps working after one is stopped.
ctl() {
    for node in rabbitmq rabbitmq2 rabbitmq3; do
        [ "$node" = "${NODE:-}" ] && continue
        if out=$(docker exec "$node" rabbitmqctl "$@" 2>/dev/null); then
            printf '%s\n' "$out"
            return 0
        fi
    done
    return 1
}

nodes_up=$(ctl -q cluster_status | awk '/Running Nodes/{on=1;next} on&&/^rabbit@/{n++} on&&/^[A-Z]/{exit} END{print n+0}')
[ "$nodes_up" -eq 3 ] || { echo "need three running nodes, found $nodes_up. run make start-cluster" >&2; exit 1; }

# The leader of the accounting queue, unless one was named on the command line.
if [ -z "$NODE" ]; then
    leader=$(ctl -q list_queues name leader | awk '$1=="accounting"{print $2}')
    NODE=$(printf '%s' "$leader" | sed 's/^rabbit@//')
    echo "accounting is led by $leader, so that is the node to stop"
fi

before_orders=$(psql "select count(*) from orders;")
before_entries=$(psql "select count(*) from accounting_entry;")

echo "placing $ORDERS orders, stopping $NODE part way through"
i=0
while [ "$i" -lt "$ORDERS" ]; do
    i=$((i + 1))
    curl -sS -o /dev/null -X POST localhost:8080/orders \
        -H 'Content-Type: application/json' \
        -d "{\"customerId\":\"node-loss-$i\",\"amountUnits\":$i}" || echo "  order $i was refused"

    if [ "$i" -eq $((ORDERS / 3)) ]; then
        echo "  --- stopping $NODE at order $i ---"
        $COMPOSE stop "$NODE" >/dev/null 2>&1
        echo "  --- stopped ---"
    fi
done

echo "waiting for the backlog to drain"
started=$(date +%s)
while :; do
    unpublished=$(psql "select count(*) from outbox where published_at is null;")
    entries=$(psql "select count(*) from accounting_entry;")
    [ "$unpublished" -eq 0 ] && [ "$((entries - before_entries))" -ge "$ORDERS" ] && break
    if [ "$(( $(date +%s) - started ))" -gt 180 ]; then
        echo "  gave up waiting: $unpublished unpublished, $((entries - before_entries)) of $ORDERS recorded"
        break
    fi
    sleep 2
done

echo
echo "orders placed:        $(( $(psql "select count(*) from orders;") - before_orders )) of $ORDERS"
echo "outbox unpublished:   $(psql "select count(*) from outbox where published_at is null;")"
echo "accounting entries:   $(( $(psql "select count(*) from accounting_entry;") - before_entries )) of $ORDERS"
echo "duplicates recorded:  $(psql "select count(*) from (select message_id from processed_message group by message_id having count(*) > 1) d;")"
echo
echo "nodes still running:"
ctl -q cluster_status | awk '/Running Nodes/{on=1;next} on&&/^rabbit@/{print "  " $0} on&&/^[A-Z]/{exit}'
echo "leaders now:"
ctl -q list_queues name leader | sed 's/^/  /'

echo
echo "bring the node back with: $COMPOSE start $NODE"
