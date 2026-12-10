#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Drives the transactions lab: chapter 8 of Kafka: The Definitive Guide.
#
#   ./src/kafka/transactions-lab.sh build [args...]  (re)build the lab image
#   ./src/kafka/transactions-lab.sh topics           create the lab's topics
#   ./src/kafka/transactions-lab.sh run [scenario]   fencing | abort | open | timeout |
#                                                    atomic | eos | idempotence | perf |
#                                                    sideeffects | all
#   ./src/kafka/transactions-lab.sh list             the scenarios and what each shows
#   ./src/kafka/transactions-lab.sh peek <topic> [n] read records at read_uncommitted
#   ./src/kafka/transactions-lab.sh reset            delete and recreate the lab topics
#
# Needs a running broker. See src/kafka/TRANSACTIONS-LAB.en.md for what each scenario
# proves and the output it should produce.

set -eu

IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
BROKER_CONTAINER=${KAFKA_CONTAINER:-kafka}
BOOTSTRAP=${KAFKA_ADDR:-kafka:9092}
PARTITIONS=${TX_LAB_PARTITIONS:-2}
REPLICATION=${TX_LAB_REPLICATION_FACTOR:-1}

TOPIC_A=${TX_LAB_TOPIC_A:-tx-lab.a}
TOPIC_B=${TX_LAB_TOPIC_B:-tx-lab.b}
INPUT=${TX_LAB_INPUT_TOPIC:-tx-lab.input}
OUTPUT=${TX_LAB_OUTPUT_TOPIC:-tx-lab.output}
PERF=${TX_LAB_PERF_TOPIC:-tx-lab.perf}
TOPICS="$TOPIC_A $TOPIC_B $INPUT $OUTPUT $PERF"
GROUP=${TX_LAB_GROUP:-tx-lab-eos}

SCENARIOS="fencing abort open timeout atomic eos idempotence perf sideeffects all"

# Extra compose files, deliberately unquoted below so several -f flags can be given.
# Compose calls every running service outside its file set an orphan, so beside the
# three-broker cluster it warns about kafka-2 and kafka-3 unless named here:
#
#   EXTRA_COMPOSE_FILES="-f compose.kafka-cluster.yaml" ./src/kafka/transactions-lab.sh run
#
# The warning is harmless -- but never answer it with --remove-orphans, which deletes
# the containers the lab is running against.
EXTRA_COMPOSE_FILES=${EXTRA_COMPOSE_FILES:-}

# A leftover export is the usual way a plaintext run breaks. The lab overlays pass these
# variables through from the shell, so a session that still has them from a secure-broker
# run makes the lab offer SASL to a broker that has none. The client's own error for that
# -- "Unexpected handshake request with client mechanism PLAIN, enabled mechanisms are []"
# -- never mentions the environment, so say it here instead.
if [ -n "${KAFKA_SASL_MECHANISM:-}" ]; then
    echo "note: KAFKA_SASL_MECHANISM=$KAFKA_SASL_MECHANISM is set; this lab will authenticate." >&2
    echo "      Against the plaintext default broker, clear it first:" >&2
    echo "      unset KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD" >&2
fi

# compose reads both env files by name, so the optional one has to exist.
[ -f .env.override ] || touch .env.override

usage() {
    sed -n '6,17p' "$0" | sed 's/^# \{0,1\}//'
}

compose() {
    docker compose --env-file .env --env-file .env.override \
        -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
        -f compose.extras.yaml -f compose.kafka-transactions.yaml $EXTRA_COMPOSE_FILES "$@"
}

cli() {
    tool=$1
    shift
    docker exec "$BROKER_CONTAINER" "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@"
}

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

case $COMMAND in
    build)
        # `make build service=transactions-lab` cannot see this service: the build
        # target's file set does not include compose.kafka-transactions.yaml. Run and
        # topics only build the image when it is missing, never when it is stale, so
        # this is what to use after changing the lab's Kotlin. Arguments pass through,
        # e.g. `build --no-cache`.
        echo "building the transactions-lab image"
        compose build "$@" transactions-lab
        echo "built; run a scenario with: $0 run"
        ;;

    topics)
        # Two partitions, so the atomic scenario spans more than one and the guarantee
        # being shown is not trivially true of a single-partition write.
        for topic in $TOPICS; do
            cli kafka-topics.sh --create --if-not-exists --topic "$topic" \
                --partitions "$PARTITIONS" --replication-factor "$REPLICATION" 2>/dev/null \
                && echo "created $topic ($PARTITIONS partitions)" \
                || echo "exists  $topic"
        done
        ;;

    run)
        scenario=${1:-all}
        case " $SCENARIOS " in
            *" $scenario "*) ;;
            *) echo "unknown scenario: $scenario" >&2; echo "scenarios: $SCENARIOS" >&2; exit 2 ;;
        esac
        # --no-deps so a --force-recreate can never reach the broker: it keeps its log
        # directory inside the container, so recreating it destroys every topic in the
        # demo. The lab needs a running broker, not a new one.
        TX_LAB_SCENARIO=$scenario compose run --rm --no-deps transactions-lab "$scenario"
        ;;

    list)
        compose run --rm --no-deps transactions-lab --list
        ;;

    peek)
        [ $# -ge 1 ] || { echo "usage: transactions-lab.sh peek <topic> [count]" >&2; exit 2; }
        topic=$1
        count=${2:-20}
        # read_uncommitted on purpose: at read_committed an aborted record is invisible,
        # and seeing that it is nonetheless in the log is the point of peeking.
        cli kafka-console-consumer.sh --topic "$topic" --from-beginning \
            --max-messages "$count" --isolation-level read_uncommitted \
            --property print.key=true 2>/dev/null
        ;;

    reset)
        # The scenarios count records, so a rerun on a topic that still holds the last
        # run's output reports numbers that mean nothing.
        for topic in $TOPICS; do
            cli kafka-topics.sh --delete --topic "$topic" >/dev/null 2>&1 || true
        done
        cli kafka-consumer-groups.sh --delete --group "$GROUP" >/dev/null 2>&1 || true
        # Deletion is asynchronous; recreating too soon gets the topic on its way out.
        sleep 3
        "$0" topics
        echo "reset; run again with: $0 run"
        ;;

    -h|--help|help)
        usage
        ;;

    *)
        echo "unknown command: $COMMAND" >&2
        usage
        exit 2
        ;;
esac
