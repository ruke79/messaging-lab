#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Drives the Kafka Streams lab: chapters 2 to 7 of Mastering Kafka Streams and ksqlDB.
#
#   ./src/kafka/streams-lab.sh topics            create the topics the labs read and write
#   ./src/kafka/streams-lab.sh seed [what]       catalog | orders <n> | payments |
#                                                poison | tombstone <product id>
#   ./src/kafka/streams-lab.sh run <lab>         topology | stateless | stateful | windows | state | processor
#   ./src/kafka/streams-lab.sh logs              follow the running lab
#   ./src/kafka/streams-lab.sh query <path>      interactive query, e.g. store/revenue-by-product
#   ./src/kafka/streams-lab.sh peek <topic> [n]  read n records from a lab topic
#   ./src/kafka/streams-lab.sh internal          the internal topics the labs created
#   ./src/kafka/streams-lab.sh lag [lab]         consumer lag for a lab's application id
#   ./src/kafka/streams-lab.sh reset [lab]       stop, wipe state and offsets, start again
#   ./src/kafka/streams-lab.sh build [args...]   (re)build the lab image after a code change
#
# Needs compose.kafka-streams.yaml to be up. See src/kafka/STREAM-PROCESSING-LAB.en.md.

set -eu

IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
BOOTSTRAP=${KAFKA_ADDR:-kafka:9092}
QUERY_PORT=${STREAMS_LAB_QUERY_PORT:-7000}
PARTITIONS=${KAFKA_TOPIC_PARTITIONS:-3}
# One replica suits the single-broker demo. On compose.kafka-cluster.yaml this has to be
# 3: those brokers carry min.insync.replicas=2, a new topic inherits it, and a one
# replica topic can never satisfy it. The same variable reaches Kafka Streams through
# compose.kafka-streams-cluster.yaml for its own repartition and changelog topics.
# require_cluster_overlays below refuses to run rather than let this stay at 1 there.
REPLICATION=${STREAMS_LAB_REPLICATION_FACTOR:-1}

# Extra compose files, deliberately unquoted below so several -f flags can be given at
# once. On the three-broker cluster both of these are required, and require_cluster_overlays
# below enforces it:
#
#   export EXTRA_COMPOSE_FILES="-f compose.kafka-cluster.yaml -f compose.kafka-streams-cluster.yaml"
#
# The cluster overlay is what stops compose reporting kafka-2 and kafka-3 as orphans --
# it reports every running service it cannot see in its file set. Never answer that
# warning with --remove-orphans, which deletes the very brokers the lab runs against.
# The streams-cluster overlay is the one that matters for correctness: `run` recreates
# the lab container, and without it the container comes back on a single bootstrap
# address with replication factor 1.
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

# Every topic the labs read or write. They are created explicitly because the demo's
# broker runs with auto.create.topics.enable=false -- and because the partition count is
# not incidental: orders.enriched and products must match, or the stateful lab's join
# fails at startup with a co-partitioning error.
#
# The demo's checkout creates `orders` itself and is the real source of it. It is listed
# here as well so that the labs can be run against a bare broker, with `seed orders`
# standing in for checkout.
TOPICS="orders orders.enriched orders.alerts orders.valid orders.invalid \
orders.revenue.by-product orders.revenue.by-minute orders.sessions \
orders.settled orders.stats payments"
# Read as tables, so they are compacted: only the latest row per key is worth keeping,
# and a tombstone has to survive long enough to be seen.
COMPACTED="products currency-rates"

LABS="topology stateless stateful windows state processor"

usage() {
    sed -n '6,19p' "$0" | sed 's/^# \{0,1\}//'
}

compose() {
    docker compose --env-file .env --env-file .env.override \
        -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
        -f compose.extras.yaml -f compose.kafka-streams.yaml $EXTRA_COMPOSE_FILES "$@"
}

network() {
    docker inspect kafka \
        --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}'
}

cli() {
    tool=$1
    shift
    docker run --rm --network "$(network)" "$IMAGE" \
        "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@"
}

running() {
    docker inspect streams-lab >/dev/null 2>&1
}

# The state volume carries the compose project prefix, and the project name is not
# something to guess -- it defaults to the start directory's name but COMPOSE_PROJECT_NAME
# overrides it, and the separator is a convention. Ask Docker for the volume carrying the
# right labels instead, and keep the guess only as a fallback.
lab_state_volume() {
    project=$(docker inspect kafka \
        --format '{{index .Config.Labels "com.docker.compose.project"}}' 2>/dev/null || true)
    if [ -n "$project" ]; then
        vol=$(docker volume ls -q \
            --filter "label=com.docker.compose.project=$project" \
            --filter "label=com.docker.compose.volume=streams-lab-state" 2>/dev/null || true)
        if [ -n "$vol" ]; then
            echo "$vol"
            return 0
        fi
    fi
    guess=${COMPOSE_PROJECT_NAME:-$(basename "$PWD" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]//g')}
    echo "${guess}_streams-lab-state"
}

# The three-broker cluster is running but this invocation does not name its overlays.
# That is worth stopping on rather than warning about, because `run` recreates the lab
# container: without compose.kafka-streams-cluster.yaml it comes back on a single
# bootstrap address with replication factor 1, and on a cluster carrying
# min.insync.replicas=2 a one-replica changelog topic can never be written to. The
# stateless exercises survive it and the stateful ones die with NOT_ENOUGH_REPLICAS,
# which names an internal topic and not this.
require_cluster_overlays() {
    docker inspect kafka-2 >/dev/null 2>&1 || return 0
    case "$EXTRA_COMPOSE_FILES" in
        *compose.kafka-streams-cluster.yaml*) ;;
        *)
            echo "error: kafka-2 is running, so this is the three-broker cluster, but" >&2
            echo "       EXTRA_COMPOSE_FILES does not name the cluster overlays." >&2
            echo "       Set them first, in this shell:" >&2
            echo >&2
            echo '         export EXTRA_COMPOSE_FILES="-f compose.kafka-cluster.yaml -f compose.kafka-streams-cluster.yaml"' >&2
            echo '         export STREAMS_LAB_REPLICATION_FACTOR=3' >&2
            echo >&2
            echo "       See src/kafka/STREAM-PROCESSING-LAB.en.md, 'Running against the" >&2
            echo "       three broker cluster'. To run against a single broker anyway," >&2
            echo "       stop the cluster first." >&2
            exit 2
            ;;
    esac
    if [ "$REPLICATION" = "1" ]; then
        echo "error: STREAMS_LAB_REPLICATION_FACTOR is 1 on the three-broker cluster." >&2
        echo "       Those brokers carry min.insync.replicas=2, which a new topic" >&2
        echo "       inherits, and a one-replica topic can never satisfy it." >&2
        echo "       export STREAMS_LAB_REPLICATION_FACTOR=3" >&2
        exit 2
    fi
}

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

case $COMMAND in
    -h|--help|help) ;;
    *) require_cluster_overlays ;;
esac

case $COMMAND in
    topics)
        for topic in $TOPICS; do
            cli kafka-topics.sh --create --if-not-exists --topic "$topic" \
                --partitions "$PARTITIONS" --replication-factor "$REPLICATION" 2>/dev/null \
                && echo "created $topic ($PARTITIONS partitions)" \
                || echo "exists  $topic"
        done
        for topic in $COMPACTED; do
            cli kafka-topics.sh --create --if-not-exists --topic "$topic" \
                --partitions "$PARTITIONS" --replication-factor "$REPLICATION" \
                --config cleanup.policy=compact 2>/dev/null \
                && echo "created $topic ($PARTITIONS partitions, compacted)" \
                || echo "exists  $topic"
        done
        ;;

    build)
        # `make build` cannot reach this service: its file set does not include
        # compose.kafka-streams.yaml, so the service is unknown there. This builds it
        # with the overlay in place. Do it after changing the lab's Kotlin, since the
        # seed/run subcommands only build the image when it is missing, never when it is
        # merely stale. Extra arguments pass through, e.g. `build --no-cache`.
        echo "building the streams-lab image"
        compose build "$@" streams-lab
        echo "built; run a lab with: $0 run <lab>"
        ;;

    seed)
        what=${1:-catalog}
        # Guarded rather than `shift 2>/dev/null || true`, which does not work. With no
        # positional parameters left, shift fails -- and in dash, which is /bin/sh on
        # Debian and Ubuntu, a failing special builtin exits a non-interactive shell
        # outright, redirection and `|| true` notwithstanding. So `seed` with no argument,
        # the documented and most common form, killed this script before it produced
        # anything.
        [ $# -eq 0 ] || shift
        # The seeder is the same jar as the labs, run once and told to exit.
        compose run --rm --no-deps streams-lab seed "$what" "$@"
        ;;

    run)
        [ $# -ge 1 ] || { echo "usage: streams-lab.sh run <lab>" >&2; echo "labs: $LABS" >&2; exit 2; }
        lab=$1
        shift
        case " $LABS " in
            *" $lab "*) ;;
            *) echo "unknown lab: $lab" >&2; echo "labs: $LABS" >&2; exit 2 ;;
        esac
        echo "starting the $lab lab"
        # --no-deps matters more than it looks. Without it, --force-recreate
        # recreates the kafka container this lab depends on, and the broker keeps
        # its log directory inside the container, so every topic and every record
        # in the demo is destroyed. The lab needs a running broker, not a new one.
        STREAMS_LAB=$lab compose up --detach --force-recreate --no-deps streams-lab
        echo
        echo "following the log; Ctrl-C stops watching, not the lab"
        sleep 2
        compose logs --follow --tail 200 streams-lab
        ;;

    logs)
        compose logs --follow --tail 200 streams-lab
        ;;

    query)
        [ $# -ge 1 ] || { echo "usage: streams-lab.sh query <path>" >&2; exit 2; }
        curl -sS "http://localhost:$QUERY_PORT/$1" | (jq . 2>/dev/null || cat)
        echo
        ;;

    peek)
        [ $# -ge 1 ] || { echo "usage: streams-lab.sh peek <topic> [count]" >&2; exit 2; }
        topic=$1
        count=${2:-10}
        cli kafka-console-consumer.sh --topic "$topic" --from-beginning \
            --max-messages "$count" --property print.key=true 2>/dev/null
        ;;

    internal)
        # Repartition and changelog topics are created by Kafka Streams itself and are
        # named after the application id. Seeing them is the point: they are the cost of
        # the key-changing and stateful operators in the topology.
        echo "--- repartition and changelog topics ---"
        cli kafka-topics.sh --list 2>/dev/null | grep '^streams-lab-' || echo "(none yet)"
        ;;

    lag)
        lab=${1:-stateless}
        cli kafka-consumer-groups.sh --describe --group "streams-lab-$lab" 2>/dev/null
        ;;

    reset)
        lab=${1:-stateless}
        group="streams-lab-$lab"
        echo "stopping the lab"
        # Removed rather than stopped, both because the volume below cannot be removed
        # while a container mounts it, and because the reset tool refuses to work on a
        # group that still has members.
        compose rm -f -s streams-lab >/dev/null 2>&1 || true

        # Leaving the group takes a moment even after a clean stop, and the reset tool's
        # refusal is the whole failure mode this wait exists to avoid.
        echo "waiting for $group to have no members"
        i=0
        while [ "$i" -lt 30 ]; do
            state=$(cli kafka-consumer-groups.sh --describe --group "$group" --state \
                2>/dev/null | awk 'NR > 1 && NF { print $(NF-1) }' | head -1)
            case ${state:-Empty} in
                Empty|Dead|"") break ;;
            esac
            i=$((i + 1))
            sleep 1
        done

        # The reset tool rewinds the offsets and deletes the internal topics; the local
        # state directory has to go separately, because it lives on a volume.
        #
        # Its output and its exit status are NOT discarded, and that is deliberate. When
        # this swallowed both, a refused reset was indistinguishable from a successful
        # one: the offsets stayed where they were, the next run had nothing to read, and
        # Kafka Streams reported it as "Processed 0 total records" with "No partitions
        # were buffered locally" -- which reads like a broken topology rather than like a
        # reset that never happened.
        if ! docker run --rm --network "$(network)" "$IMAGE" \
            /opt/kafka/bin/kafka-streams-application-reset.sh \
            --bootstrap-server "$BOOTSTRAP" --application-id "$group" \
            --input-topics "${KAFKA_TOPIC:-orders},orders.enriched,products,currency-rates,payments"
        then
            echo >&2
            echo "error: the reset tool refused; $group was NOT rewound." >&2
            echo "       Its own message is above. The usual cause is the group still" >&2
            echo "       having members -- check with:" >&2
            echo "         ./src/kafka/kafka-admin.sh groups" >&2
            exit 1
        fi

        docker volume rm -f "$(lab_state_volume)" >/dev/null 2>&1 || true
        echo "reset $group; run it again with: $0 run $lab"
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
