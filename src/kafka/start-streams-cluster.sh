#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Brings up the demo on the three-broker cluster with the Kafka Streams lab, and
# nothing else: no ksqlDB, no consumer lab, no scaled consumers.
#
#   ./src/kafka/start-streams-cluster.sh                 up, create topics, seed
#   ./src/kafka/start-streams-cluster.sh --run stateless  the same, then run a lab
#   ./src/kafka/start-streams-cluster.sh --brokers-only   skip the demo's services
#   ./src/kafka/start-streams-cluster.sh --no-seed        topics but no reference data
#   ./src/kafka/start-streams-cluster.sh --keep           do not recreate containers
#
# This exists because the sequence has four ways to go wrong and each one fails
# somewhere other than where the mistake was:
#
#   * The cluster overlay has to be in EVERY compose command, or a recreate quietly
#     drops what it added. See src/kafka/README.en.md, "Working with an overlay".
#   * compose.kafka-streams-cluster.yaml has to be there too, or the lab comes back on
#     one bootstrap address with replication factor 1 -- and one replica cannot satisfy
#     the cluster's min.insync.replicas=2, so the stateful exercises die with
#     NOT_ENOUGH_REPLICAS naming an internal topic.
#   * streams-lab.sh creates the lab's topics from the host, so it needs the replication
#     factor in the environment as well as in the container.
#   * Topics have to exist before a lab runs, or Kafka Streams fails the assignment with
#     MissingSourceTopicException and shuts the client down.
#
# See src/kafka/STREAM-PROCESSING-LAB.en.md for what each exercise shows.

set -eu

usage() {
    sed -n '5,29p' "$0" | sed 's/^# \{0,1\}//'
}

BROKERS_ONLY=no
SEED=yes
RECREATE=yes
RUN_LAB=

while [ $# -gt 0 ]; do
    case $1 in
        --brokers-only) BROKERS_ONLY=yes ;;
        --no-seed) SEED=no ;;
        --keep) RECREATE=no ;;
        --run) shift; [ $# -ge 1 ] || { echo "--run needs a lab name" >&2; exit 2; }; RUN_LAB=$1 ;;
        -h|--help|help) usage; exit 0 ;;
        *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
    shift
done

[ -f compose.yaml ] || { echo "run this from the repository root" >&2; exit 2; }
# compose reads both env files by name, so the optional one has to exist.
[ -f .env.override ] || touch .env.override

# The cluster overlay and the Streams overlays, in the order the compose files
# document: each cluster file after the overlay it amends, extras always last.
CLUSTER="-f compose.kafka-cluster.yaml"
STREAMS="-f compose.kafka-streams.yaml -f compose.kafka-streams-cluster.yaml"
BASE="-f compose.yaml -f compose.full.yaml"
OBS="-f compose.observability.yaml"
EXTRAS="-f compose.extras.yaml"

compose() {
    # shellcheck disable=SC2086
    docker compose --env-file .env --env-file .env.override \
        $BASE $OBS $CLUSTER $STREAMS $EXTRAS "$@"
}

# KAFKA_OPTS is cleared on every probe below: the image sets it to load the OTel agent,
# every bin/ script inherits it, and an instrumented JVM costs seconds and memory for a
# question this simple.
topic_list() {
    compose exec -e KAFKA_OPTS= -T kafka \
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null
}

topic_exists() {
    topic_list | grep -qx "$1"
}

wait_for_topic() {
    i=0
    while [ "$i" -lt "${2:-60}" ]; do
        if topic_exists "$1"; then return 0; fi
        i=$((i + 1))
        sleep 1
    done
    return 1
}

# What streams-lab.sh needs to agree with all of the above. Exported rather than
# printed as advice: this script is the thing that gets it right.
EXTRA_COMPOSE_FILES="$CLUSTER -f compose.kafka-streams-cluster.yaml"
STREAMS_LAB_REPLICATION_FACTOR=3
export EXTRA_COMPOSE_FILES STREAMS_LAB_REPLICATION_FACTOR

# A leftover export from a secure-broker run makes every client here offer SASL to a
# plaintext broker, and the client's error for that never mentions the environment.
if [ -n "${KAFKA_SASL_MECHANISM:-}" ]; then
    echo "note: KAFKA_SASL_MECHANISM is set; clearing it for this run." >&2
    unset KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD
fi

echo "==> brokers"
# Brokers first, alone, and with --wait. A cluster that cannot form a quorum then fails
# here, where the message is about the brokers, instead of later as a topic that cannot
# be created or a lab that cannot find its source topics.
if [ "$RECREATE" = yes ]; then
    # shellcheck disable=SC2086
    compose up --force-recreate --remove-orphans --detach --wait --no-deps kafka kafka-2 kafka-3
else
    # shellcheck disable=SC2086
    compose up --detach --wait --no-deps kafka kafka-2 kafka-3
fi

if [ "$RECREATE" = yes ]; then
    echo
    echo "==> the lab's local state, which the brokers just outlived"
    # Recreating the brokers emptied every topic, including the lab's changelogs. The
    # lab's RocksDB directory is a NAMED volume, so it survives that and now describes a
    # cluster that no longer exists: checkpointed offsets point past the end of brand new
    # topics. Kafka Streams fails on the first poll with OffsetOutOfRangeException and
    # "Updating global state failed due to inconsistent local state", which says nothing
    # about volumes, and the assignor reports every task as corrupted
    # (endOffsetSum=0 smaller than offsetSum=N).
    #
    # Wiping the cluster and keeping the state that describes it is the asymmetry. Since
    # the brokers were just recreated the local state is stale by definition, so drop it.
    # The container has to be removed, not merely stopped, before its volume can go.
    compose rm -f -s streams-lab >/dev/null 2>&1 || true
    vol=$(docker inspect kafka \
        --format '{{index .Config.Labels "com.docker.compose.project"}}' 2>/dev/null || true)
    if [ -n "$vol" ]; then
        vol=$(docker volume ls -q \
            --filter "label=com.docker.compose.project=$vol" \
            --filter "label=com.docker.compose.volume=streams-lab-state" 2>/dev/null || true)
    fi
    if [ -n "$vol" ]; then
        docker volume rm -f "$vol" >/dev/null 2>&1 && echo "removed $vol" || echo "could not remove $vol"
    else
        echo "no state volume yet, nothing to clear"
    fi
fi

echo
echo "==> checking the quorum is real"
# Three brokers answering is what makes a replication.factor=3 topic creatable, and a
# port check cannot say that. KAFKA_OPTS is cleared so the probe does not load the OTel
# agent, which costs seconds and memory here for nothing.
brokers=$(compose exec -e KAFKA_OPTS= -T kafka \
    /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092 2>/dev/null \
    | grep -c ' (id: ' || true)
echo "brokers answering: ${brokers:-0}"
if [ "${brokers:-0}" -lt 3 ]; then
    echo "error: fewer than three brokers are answering, so a replication.factor=3" >&2
    echo "       topic cannot be created and the labs would fail later." >&2
    echo "       See src/kafka/README.en.md, 'When the cluster cannot form a quorum'." >&2
    exit 1
fi

# Everything from here on is brought up WITHOUT --force-recreate, deliberately. The
# brokers keep their log directory inside the container, so a --force-recreate aimed at
# the whole file set would recreate them too and take every topic with it -- including
# the ones this script is about to create. The brokers were already recreated above,
# once, which is where that belongs.
if [ "$BROKERS_ONLY" = no ]; then
    echo
    echo "==> the demo, so that checkout produces orders"
    compose up --remove-orphans --detach

    # Recreating the brokers above emptied them, and checkout provisions orders and
    # orders.dlq only at ITS OWN startup -- so a checkout that was already running does
    # not put them back. orders.dlq is the one that bites: the lab's topic list does not
    # include it, auto-creation is off, and fraud-detection's dead letter producer only
    # needs it once something fails. Recreating just checkout is the remedy the README
    # gives for this; --no-deps so it does not recreate the brokers and undo the point.
    #
    # Guarded on the topic rather than on whether the brokers were recreated, so this is
    # idempotent and also fixes a tree that arrived here missing it for another reason.
    echo
    echo "==> the demo's own topics (orders, orders.dlq)"
    if topic_exists orders.dlq; then
        echo "orders.dlq exists"
    else
        echo "orders.dlq is missing; recreating checkout so it provisions again"
        compose up --force-recreate --no-deps --detach checkout
        if wait_for_topic orders.dlq 60; then
            echo "orders.dlq created"
        else
            echo "error: checkout did not provision orders.dlq within 60s." >&2
            echo "       Check 'docker logs checkout'. Without it, a failed record in" >&2
            echo "       fraud-detection has nowhere to go and auto-creation is off." >&2
            exit 1
        fi
    fi
else
    echo
    echo "==> streams-lab only (--brokers-only)"
    echo "    Nothing will produce to 'orders'. Use 'streams-lab.sh seed orders <n>'"
    echo "    in place of checkout."
    compose up --detach --no-deps streams-lab
fi

echo
echo "==> the lab's topics, at replication factor $STREAMS_LAB_REPLICATION_FACTOR"
./src/kafka/streams-lab.sh topics

if [ "$SEED" = yes ]; then
    echo
    echo "==> reference data (catalog and currency rates)"
    # Before any query or topology runs: a stream-table join started against a topic
    # that already holds history races its own table, and an inner join drops every
    # record that arrives before its row does.
    ./src/kafka/streams-lab.sh seed

    # Verify it landed. An empty products topic is the quietest failure this lab has: the
    # stateful topology INNER joins orders.enriched against the products KTable, and an
    # inner join against an empty table drops every record. The lab then starts, reaches
    # RUNNING, reports zero lag because it really did read everything -- and
    # `query store/revenue-by-product` returns [] with nothing anywhere saying why.
    offsets=$(compose exec -e KAFKA_OPTS= -T kafka \
        /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic products \
        2>/dev/null || true)
    if [ -z "$offsets" ]; then
        echo "note: could not read products' end offsets; the seed is unverified."
    else
        total=$(echo "$offsets" | awk -F: '{ sum += $3 } END { print sum + 0 }')
        if [ "$total" -gt 0 ]; then
            echo "products holds $total records"
        else
            echo "error: products is empty after seeding." >&2
            echo "       The stateful lab inner joins against it, so every record would be" >&2
            echo "       dropped and the interactive query would return []." >&2
            echo "       Run './src/kafka/streams-lab.sh seed' by hand and read its output." >&2
            exit 1
        fi
    fi
fi

echo
echo "Ready. The cluster is up with the Streams lab and no ksqlDB."
echo
echo "This shell already has what the lab driver needs:"
echo "  EXTRA_COMPOSE_FILES=\"$EXTRA_COMPOSE_FILES\""
echo "  STREAMS_LAB_REPLICATION_FACTOR=$STREAMS_LAB_REPLICATION_FACTOR"
echo "A NEW shell does not -- export both there, or use this script again."
echo
if [ -n "$RUN_LAB" ]; then
    echo "==> running the $RUN_LAB lab"
    exec ./src/kafka/streams-lab.sh run "$RUN_LAB"
fi
echo "Next:"
echo "  ./src/kafka/streams-lab.sh run topology     # the graph, nothing stateful"
echo "  ./src/kafka/streams-lab.sh run stateless    # produces orders.enriched"
echo "  ./src/kafka/streams-lab.sh run stateful     # the first one that needs RF=3"
echo "  ./src/kafka/kafka-admin.sh lag              # is checkout producing?"
