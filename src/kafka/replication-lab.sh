#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Decides the replication factor for a topic by measuring what each one survives.
#
#   ./src/kafka/replication-lab.sh matrix     the whole table: 0, 1 and 2 brokers down
#   ./src/kafka/replication-lab.sh durability why replicas, and not fsync on the leader
#   ./src/kafka/replication-lab.sh phase N    one phase, with N brokers already down
#   ./src/kafka/replication-lab.sh summary    reprint the table from the last run
#   ./src/kafka/replication-lab.sh build      (re)build the lab image after a code change
#   ./src/kafka/replication-lab.sh reset      delete the lab's topics and state
#
# `matrix` stops brokers and starts them again, including when interrupted. It
# uses its own topics (repl-lab.*) and never touches `orders`. Needs the three
# brokers of compose.kafka-cluster.yaml; it refuses to guess on fewer.
#
# See src/kafka/REPLICATION-LAB.en.md for what the table means.

set -eu

STATE_DIR=${REPLICATION_LAB_STATE_DIR:-./.replication-lab}
PREFIX=${REPLICATION_LAB_PREFIX:-repl-lab.}
IMAGE=${REPLICATION_LAB_IMAGE:-ghcr.io/open-telemetry/demo:latest-replication-lab}
STOPPED=""

usage() {
    sed -n '6,18p' "$0" | sed 's/^# \{0,1\}//'
}

# Brokers by compose SERVICE label, with exact-name fallback for brokers started
# outside compose. Same convention as the harnesses under test/.
brokers() {
    found=$(for service in kafka kafka-2 kafka-3; do
        docker ps -a --filter "label=com.docker.compose.service=$service" --format '{{.Names}}'
    done | sort -u)
    if [ -z "$(printf '%s' "$found" | tr -d '[:space:]')" ]; then
        found=$(for name in kafka kafka-2 kafka-3; do
            docker ps -a --filter "name=^${name}$" --format '{{.Names}}'
        done | sort -u)
    fi
    printf '%s\n' "$found" | grep -v '^$' || true
}

# The container running a given broker id. The demo names them kafka, kafka-2,
# kafka-3 and the node ids are 1, 2, 3, so the first has no suffix.
broker_named() {
    id=$1
    if [ "$id" = "1" ]; then
        brokers | grep -x 'kafka' || brokers | head -1
    else
        brokers | grep -x "kafka-$id" || brokers | sed -n "${id}p"
    fi
}

restore() {
    for broker in $STOPPED; do
        echo "restarting $broker"
        docker start "$broker" >/dev/null 2>&1 || true
    done
    STOPPED=""
}
trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

network_of() {
    docker inspect "$1" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' 2>/dev/null
}

# One phase, in a container on the brokers' network. Any further arguments are
# NAME=VALUE pairs passed through as environment.
run_phase() {
    down=$1
    shift
    first=$(brokers | head -1)
    net=$(network_of "$first")
    bootstrap=$(brokers | while read -r b; do
        [ "$(docker inspect "$b" --format '{{.State.Running}}' 2>/dev/null)" = "true" ] && printf '%s:9092,' "$b"
    done | sed 's/,$//')
    [ -n "$bootstrap" ] || { echo "no running broker to talk to" >&2; exit 1; }
    mkdir -p "$STATE_DIR"
    # Turn each NAME=VALUE into a -e pair by rotating it to the end of "$@".
    # Quoting matters here: the verify labels contain spaces, and building the
    # arguments as one string would split them.
    pairs=$#
    while [ "$pairs" -gt 0 ]; do
        pair=$1
        shift
        set -- "$@" -e "$pair"
        pairs=$((pairs - 1))
    done
    docker run --rm --network "$net" \
        -v "$(cd "$STATE_DIR" && pwd):/state" \
        -e "KAFKA_ADDR=$bootstrap" \
        -e "REPLICATION_LAB_BROKERS_DOWN=$down" \
        -e "REPLICATION_LAB_PREFIX=$PREFIX" \
        "$@" "$IMAGE"
}

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

case $COMMAND in
    build)
        docker compose --env-file .env --env-file .env.override \
            -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
            -f compose.extras.yaml -f compose.kafka-replication.yaml build "$@" replication-lab
        ;;

    phase)
        down=${1:-0}
        [ $# -gt 0 ] && shift
        run_phase "$down" "$@"
        ;;

    summary)
        run_phase 0 REPLICATION_LAB_SUMMARY_ONLY=true
        ;;

    matrix)
        count=$(brokers | grep -c . || true)
        if [ "$count" -lt 3 ]; then
            echo "found $count broker(s); this table needs three." >&2
            echo "Start them with: make start-kafka-cluster" >&2
            exit 1
        fi
        rm -f "$STATE_DIR/results.tsv"

        echo "=== phase 0: every broker up ==="
        run_phase 0
        echo

        # Stop the LAST brokers first. Broker 1 is where the tooling and the
        # bootstrap address point, and stopping it would measure the client
        # losing its entry point rather than the topic losing a replica.
        third=$(brokers | sed -n '3p')
        second=$(brokers | sed -n '2p')

        echo "=== phase 1: stopping $third ==="
        docker stop "$third" >/dev/null
        STOPPED="$third"
        # Long enough for the controller to fence it and the ISR to shrink,
        # which is what the phase is about; measuring during the timeout would
        # just be measuring the timeout.
        sleep 20
        run_phase 1
        echo

        echo "=== phase 2: stopping $second as well ==="
        docker stop "$second" >/dev/null
        STOPPED="$third $second"
        sleep 20
        run_phase 2
        echo

        restore
        echo "waiting for the brokers to rejoin..."
        sleep 25
        echo
        run_phase 0 REPLICATION_LAB_SUMMARY_ONLY=true
        ;;

    durability)
        count=$(brokers | grep -c . || true)
        if [ "$count" -lt 3 ]; then
            echo "found $count broker(s); this needs three." >&2
            exit 1
        fi
        rm -f "$STATE_DIR/durability.tsv"
        failures=0

        # 1. What the broker will do on its own, read back from it.
        run_phase 0 REPLICATION_LAB_STEP=flush || failures=$((failures + 1))

        # 2. Records that are acknowledged, and on nobody's disk in particular.
        seed_out=$(run_phase 0 REPLICATION_LAB_STEP=seed 2>&1) || failures=$((failures + 1))
        printf '%s\n' "$seed_out" | grep -v '^LEADER \|^HOLDER '
        leader=$(printf '%s\n' "$seed_out" | sed -n 's/^LEADER rf3=\([0-9]*\)$/\1/p' | tail -1)
        holder=$(printf '%s\n' "$seed_out" | sed -n 's/^HOLDER rf1=\([0-9]*\)$/\1/p' | tail -1)
        [ -n "$leader" ] || { echo "could not find the RF=3 leader" >&2; exit 1; }

        leader_container=$(broker_named "$leader")
        holder_container=$(broker_named "$holder")

        # 3. Kill the process outright. SIGKILL gives it no chance to flush --
        #    and it does not have to, because the page cache belongs to the
        #    kernel and the kernel is still running.
        echo "killing the RF=3 leader ($leader_container, SIGKILL -- no chance to flush)"
        docker kill -s KILL "$leader_container" >/dev/null 2>&1 || true
        STOPPED="$leader_container"
        sleep 5
        docker start "$leader_container" >/dev/null 2>&1 || true
        STOPPED=""
        echo "restarted it; waiting for the cluster to settle"
        sleep 30
        run_phase 0 REPLICATION_LAB_STEP=verify \
            REPLICATION_LAB_LABEL="after SIGKILL of the leader: the process died, its disk did not" \
            || failures=$((failures + 1))

        # 4. Now destroy the data itself on one machine. Deleting the partition
        #    directories under a running broker is what losing that disk looks
        #    like from everyone else's point of view.
        echo "destroying broker $holder's copy of both topics ($holder_container)"
        docker exec "$holder_container" sh -c \
            "rm -rf /tmp/kafka-logs/${PREFIX}durable-rf3-* /tmp/kafka-logs/${PREFIX}durable-rf1-*" \
            >/dev/null 2>&1 || true
        docker restart "$holder_container" >/dev/null 2>&1 || true
        echo "restarted it; waiting for what can be re-replicated to be re-replicated"
        sleep 45
        # The RF=1 topic had its only copy there, so losing it is the expected
        # result; the RF=3 topic had two more, so losing nothing is.
        run_phase 0 REPLICATION_LAB_STEP=verify REPLICATION_LAB_EXPECT_RF1_LOSS=true \
            REPLICATION_LAB_LABEL="after destroying broker $holder's copy: RF=3 had two more, RF=1 had none" \
            || failures=$((failures + 1))

        echo "------------------------------------------------------------"
        if [ "$failures" -eq 0 ]; then
            echo "RESULT: all checks passed."
            echo
            echo "An acknowledgement means the in-sync replicas have the record, not that"
            echo "a disk does. That is safe against the process dying, because the page"
            echo "cache outlives it -- and safe against the disk dying, because two other"
            echo "machines have their own copy. Neither is true of fsync on one leader."
        else
            echo "RESULT: $failures step(s) failed."
            exit 1
        fi
        ;;

    reset)
        first=$(brokers | head -1)
        for topic in $(docker exec "$first" /opt/kafka/bin/kafka-topics.sh \
                --bootstrap-server localhost:9092 --list 2>/dev/null | grep "^$PREFIX" || true); do
            docker exec "$first" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
                --delete --topic "$topic" >/dev/null 2>&1 || true
        done
        rm -rf "$STATE_DIR"
        echo "reset; the next matrix run recreates the topics"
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
