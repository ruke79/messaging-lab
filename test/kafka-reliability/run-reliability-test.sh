#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Checks that an acknowledged record survives a broker failure, using the
# VerifiableProducer and VerifiableConsumer that ship with Kafka.
#
# The test writes to its own topic, so it never touches the demo's orders data.
#
#   ./test/kafka-reliability/run-reliability-test.sh
#   ./test/kafka-reliability/run-reliability-test.sh --scenario none
#   ./test/kafka-reliability/run-reliability-test.sh --messages 20000
#
# One broker cannot lose a replica and stay writable, so the leader-failure
# scenario needs the three brokers of compose.kafka-cluster.yaml.

set -eu

SCENARIO=leader-failure
TOPIC=reliability-test
MESSAGES=10000
THROUGHPUT=500
PARTITIONS=3
IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
OUTAGE_SECONDS=15

while [ $# -gt 0 ]; do
    case $1 in
        --scenario) SCENARIO=$2; shift 2 ;;
        --messages) MESSAGES=$2; shift 2 ;;
        --topic) TOPIC=$2; shift 2 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

# Brokers are found by their compose SERVICE label rather than by a name prefix.
#
# `name=^kafka` is an anchored substring match, not an exact one, so it also matched
# every container whose name merely starts with those letters. Compose takes the project
# name from the directory, so a fork cloned as "kafka" names its scaled replicas
# kafka-accounting-1, kafka-fraud-detection-1 and so on -- and `make start-kafka-scale`
# made the harness count seven brokers where there was one. It then cleared the "needs
# three brokers" guard on that count and asked a single broker for replication-factor 3.
#
# The broker services are kafka (compose.yaml) and kafka-2 / kafka-3 (the cluster
# overlay). Label matches are exact, so no replica can be mistaken for a broker.
BROKERS=$(for service in kafka kafka-2 kafka-3; do
    docker ps --filter "label=com.docker.compose.service=$service" \
        --filter "status=running" --format '{{.Names}}'
done | sort)

# A broker started outside compose carries no such label, so fall back to an exact
# name match -- unlike the prefix form, `^kafka$` cannot pick up a replica.
[ -n "$BROKERS" ] && [ -n "$(printf '%s' "$BROKERS" | tr -d '[:space:]')" ] || BROKERS=$(
    docker ps --filter "name=^kafka$" --filter "status=running" --format '{{.Names}}')

[ -n "$BROKERS" ] || { echo "no running kafka container found; start the demo first" >&2; exit 1; }
BROKER_COUNT=$(echo "$BROKERS" | wc -l | tr -d ' ')
NETWORK=$(docker inspect "$(echo "$BROKERS" | head -1)" \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')
BOOTSTRAP=$(echo "$BROKERS" | sed 's/$/:9092/' | paste -sd, -)

if [ "$BROKER_COUNT" -ge 3 ]; then
    REPLICATION=3
    MIN_ISR=2
else
    REPLICATION=$BROKER_COUNT
    MIN_ISR=1
fi

# Runs a Kafka CLI tool in a throwaway container on the broker network.
kafka_cli() {
    tool=$1
    shift
    docker run --rm --network "$NETWORK" "$IMAGE" \
        "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@" 2>/dev/null
}

# Maps a Kafka node id to the container that runs it.
broker_container() {
    for name in $BROKERS; do
        id=$(docker inspect "$name" --format '{{range .Config.Env}}{{println .}}{{end}}' \
            | sed -n 's/^KAFKA_NODE_ID=//p' | tail -1)
        if [ "$id" = "$1" ]; then
            echo "$name"
            return
        fi
    done
}

WORKDIR=$(mktemp -d)
VICTIM=""

# The scenario stops a broker and starts it again fifteen seconds later. Ctrl-C in
# between, or any failure in between, used to leave it stopped: cleanup only removed
# the producer and the topic. A demo missing a broker is not obviously broken from the
# outside -- the survivors keep serving -- but checkout provisions its topics at
# startup against the full broker list, so the damage surfaces much later and
# somewhere else entirely.
cleanup() {
    docker rm -f reliability-producer >/dev/null 2>&1 || true
    if [ -n "$VICTIM" ]; then
        echo "restoring $VICTIM" >&2
        docker start "$VICTIM" >/dev/null 2>&1 || true
    fi
    kafka_cli kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1 || true
    rm -rf "$WORKDIR"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "brokers:      $BROKER_COUNT ($(echo "$BROKERS" | paste -sd, -))"
echo "topic:        $TOPIC partitions=$PARTITIONS replication=$REPLICATION min.insync.replicas=$MIN_ISR"
echo "scenario:     $SCENARIO"
echo "messages:     $MESSAGES at $THROUGHPUT/s, acks=all"

if [ "$SCENARIO" = "leader-failure" ] && [ "$BROKER_COUNT" -lt 3 ]; then
    echo
    echo "SKIP: leader-failure needs three brokers; this cluster has $BROKER_COUNT."
    echo "      Start the three-broker cluster with 'make start-kafka-cluster', or run"
    echo "      '$0 --scenario none' to test durability without an outage."
    exit 0
fi

kafka_cli kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1 || true

# Creating the topic is where a wrong cluster shape first shows itself, so this one
# call keeps its stderr. Run through kafka_cli it would exit 1 under `set -e` having
# printed nothing at all, which is a bare "Error 1" from make and no way to tell a
# replication factor the cluster cannot satisfy from a broker that is simply down.
if ! create_output=$(docker run --rm --network "$NETWORK" "$IMAGE" \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --topic "$TOPIC" \
    --partitions "$PARTITIONS" --replication-factor "$REPLICATION" \
    --config "min.insync.replicas=$MIN_ISR" 2>&1); then
    echo
    echo "FAIL: could not create $TOPIC with replication-factor $REPLICATION" >&2
    echo "$create_output" >&2
    exit 1
fi

# Produce only once every partition is fully replicated, so send errors can be
# attributed to the scenario rather than to a broker that is still catching up.
echo
printf 'waiting for all %d partitions to reach full ISR' "$PARTITIONS"
waited=0
while [ "$waited" -lt 120 ]; do
    in_sync=$(kafka_cli kafka-topics.sh --describe --topic "$TOPIC" \
        | awk -v want="$REPLICATION" '/Isr:/ {
              for (i = 1; i < NF; i++) if ($i == "Isr:") { n = split($(i + 1), r, ","); if (n == want) c++ }
          } END {print c + 0}')
    [ "$in_sync" -eq "$PARTITIONS" ] && break
    printf '.'
    sleep 5
    waited=$((waited + 5))
done
echo " ${in_sync}/${PARTITIONS} in sync"

# An idempotent producer that keeps retrying for longer than a leader election
# takes, which is what Kafka: The Definitive Guide recommends over tuning the
# retry count. Without it the tool gives up mid-election and the test measures
# its default retry budget rather than the durability of the topic.
# retries is set because VerifiableProducer defaults it to 0, which idempotence
# rejects; delivery.timeout.ms is what actually bounds the retrying.
cat > "$WORKDIR/producer.properties" <<'PROPERTIES'
enable.idempotence=true
retries=2147483647
delivery.timeout.ms=120000
request.timeout.ms=30000
PROPERTIES
chmod a+r "$WORKDIR/producer.properties"

echo
echo "--- producing ---"
docker rm -f reliability-producer >/dev/null 2>&1 || true
docker run -d --name reliability-producer --network "$NETWORK" \
    -v "$WORKDIR/producer.properties:/tmp/producer.properties:ro" "$IMAGE" \
    /opt/kafka/bin/kafka-verifiable-producer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
    --max-messages "$MESSAGES" --throughput "$THROUGHPUT" --acks -1 \
    --command-config /tmp/producer.properties >/dev/null

if [ "$SCENARIO" = "leader-failure" ]; then
    sleep 5
    LEADER=$(kafka_cli kafka-topics.sh --describe --topic "$TOPIC" \
        | awk '/Partition: 0/ {for (i = 1; i < NF; i++) if ($i == "Leader:") print $(i + 1)}')
    VICTIM=$(broker_container "$LEADER")
    [ -n "$VICTIM" ] || { echo "could not map node $LEADER to a container" >&2; exit 1; }
    echo "stopping $VICTIM, the leader of partition 0 (node $LEADER)"
    docker stop "$VICTIM" >/dev/null
    sleep "$OUTAGE_SECONDS"
    echo "restarting $VICTIM"
    docker start "$VICTIM" >/dev/null
    # Back up on its own, so cleanup has nothing left to restore.
    VICTIM=""
fi

docker wait reliability-producer >/dev/null
docker logs reliability-producer > "$WORKDIR/producer.json" 2>&1

ACKED=$(grep -c '"name":"producer_send_success"' "$WORKDIR/producer.json" || true)
FAILED=$(grep -c '"name":"producer_send_error"' "$WORKDIR/producer.json" || true)
echo "acknowledged: $ACKED"
echo "send errors:  $FAILED"

echo
echo "--- reading everything back ---"
kafka_cli kafka-verifiable-consumer.sh --topic "$TOPIC" \
    --group-id "reliability-$$" --max-messages "$ACKED" \
    --reset-policy earliest > "$WORKDIR/consumer.json" 2>&1 || true

CONSUMED=$(awk -F'"count":' '/"name":"records_consumed"/ {split($2, a, ","); s += a[1]} END {print s + 0}' \
    "$WORKDIR/consumer.json")
echo "consumed:     $CONSUMED"

echo
if [ "$ACKED" -eq 0 ]; then
    echo "FAIL: the producer acknowledged nothing"
    exit 1
fi
if [ "$CONSUMED" -lt "$ACKED" ]; then
    echo "FAIL: $((ACKED - CONSUMED)) acknowledged records could not be read back"
    exit 1
fi
echo "PASS: every acknowledged record was readable back ($CONSUMED >= $ACKED)"
