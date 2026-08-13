#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Replays the dead letter queue with a dynamic shovel.
#
# This is the other half of dead lettering. Rejecting what you cannot handle is
# only useful if there is a way to put it back once the reason it failed has been
# fixed, and in RabbitMQ that way is a shovel: a broker side consumer that reads one
# queue and publishes elsewhere, acknowledging as it goes so a shovel stopped half
# way loses nothing.
#
# Kafka needs none of this. Fixing a consumer there means moving its offsets back
# and reading the same records again. Here the messages have already left their
# queue, so a replay means physically moving them.
#
#   ./test/replay-dead.sh                          # back into the accounting queue
#   DEST_QUEUE=notify ./test/replay-dead.sh         # into notify instead
#   ROUTING_KEY=order.placed ./test/replay-dead.sh  # through the orders exchange
#
# Why a queue and not the orders exchange by default: dead lettering rewrote the
# routing key to dead.accounting, and the orders exchange binds order.# and
# order.placed.#. Neither matches, so replaying through the exchange without a new
# routing key routes nowhere -- and a shovel has no mandatory flag to complain
# about it. That silent loss is what the alternate exchange on orders now catches;
# messages replayed with no matching binding pile up in orders.unroutable instead
# of disappearing.

set -eu

SHOVEL=${SHOVEL:-replay-dead}
DEAD_QUEUE=${DEAD_QUEUE:-orders.dead}
DEST_QUEUE=${DEST_QUEUE:-accounting}
ROUTING_KEY=${ROUTING_KEY:-}
VHOST_URI=${VHOST_URI:-amqp:///%2F}

rabbit() { docker compose --env-file .env exec -T rabbitmq "$@"; }

depth() {
    rabbit rabbitmqctl -q list_queues name messages 2>/dev/null \
        | awk -v q="$1" '$1==q{print $2+0; found=1} END{if(!found) print 0}'
}

before=$(depth "$DEAD_QUEUE")
if [ "$before" -eq 0 ]; then
    echo "$DEAD_QUEUE is empty, nothing to replay."
    echo "make place-poison a few times first, then run this again."
    exit 0
fi

if [ -n "$ROUTING_KEY" ]; then
    destination="\"dest-exchange\": \"orders\", \"dest-routing-key\": \"$ROUTING_KEY\""
    echo "replaying $before message(s) through the orders exchange as $ROUTING_KEY"
    echo "(one key for every message: a high value order replayed this way stops"
    echo " being one, which is the cost of routing a mixed queue through a shovel)"
else
    destination="\"dest-queue\": \"$DEST_QUEUE\""
    echo "replaying $before message(s) straight into the $DEST_QUEUE queue"
fi

# src-delete-after queue-length stops the shovel once it has drained what was in the
# queue when it started, instead of leaving it to move everything for ever after.
rabbit rabbitmqctl set_parameter shovel "$SHOVEL" "{
  \"src-protocol\": \"amqp091\",
  \"src-uri\": \"$VHOST_URI\",
  \"src-queue\": \"$DEAD_QUEUE\",
  \"src-delete-after\": \"queue-length\",
  \"dest-protocol\": \"amqp091\",
  \"dest-uri\": \"$VHOST_URI\",
  \"dest-add-forward-headers\": true,
  $destination
}" >/dev/null

waited=0
while [ "$(depth "$DEAD_QUEUE")" -gt 0 ]; do
    sleep 2
    waited=$((waited + 2))
    if [ "$waited" -gt 60 ]; then
        echo "the shovel did not drain the queue; its status:" >&2
        rabbit rabbitmqctl -q shovel_status 2>/dev/null >&2 || true
        break
    fi
done

# Clearing the parameter is what removes the shovel for good. A terminated shovel is
# still defined, and would run again the next time the broker starts.
rabbit rabbitmqctl clear_parameter shovel "$SHOVEL" >/dev/null 2>&1 || true

echo
echo "$DEAD_QUEUE now holds $(depth "$DEAD_QUEUE"), replay took ${waited}s"
echo "orders.unroutable holds $(depth orders.unroutable) -- anything here was replayed"
echo "with a routing key that matches no binding, and would have been dropped"
echo "silently without the alternate exchange on orders."
