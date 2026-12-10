#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Inspects the mirror between the primary Kafka cluster and the standby one, and
# checks that what was produced on one side arrived on the other.
#
#   ./src/kafka/kafka-mirror.sh status
#   ./src/kafka/kafka-mirror.sh verify
#   ./src/kafka/kafka-mirror.sh failover-offsets accounting
#
# Needs compose.kafka-mirror.yaml to be up.

set -eu

IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
TOPIC=${KAFKA_TOPIC:-orders}
PRIMARY=${KAFKA_PRIMARY:-kafka:9092}
STANDBY=${KAFKA_STANDBY:-kafka-dr:9092}
# MirrorMaker renames a mirrored topic with the source cluster's alias, so that
# mirroring in both directions cannot copy the same record round for ever.
MIRRORED=${KAFKA_MIRRORED_TOPIC:-primary.$TOPIC}

usage() {
    cat <<'USAGE'
usage: kafka-mirror.sh <command> [arguments]

  status                    topics and record counts on both sides
  verify                    produce into the primary and wait for it on the standby
  failover-offsets <group>  where that group would resume in the standby cluster
USAGE
}

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

docker inspect kafka-dr >/dev/null 2>&1 || {
    echo "kafka-dr is not running; start compose.kafka-mirror.yaml first" >&2
    exit 1
}
NETWORK=$(docker inspect kafka-dr \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')

cli() {
    bootstrap=$1
    tool=$2
    shift 2
    docker run --rm --network "$NETWORK" "$IMAGE" \
        "/opt/kafka/bin/$tool" --bootstrap-server "$bootstrap" "$@" 2>/dev/null
}

# Sum of the end offsets, which for a topic nothing has deleted from is the number of
# records it holds.
count() {
    cli "$1" kafka-get-offsets.sh --topic "$2" \
        | awk -F: 'NF == 3 { total += $3 } END { print total + 0 }'
}

case $COMMAND in
    status)
        echo "--- primary topics ---"
        cli "$PRIMARY" kafka-topics.sh --list | grep -v '^__' || true
        echo "--- standby topics ---"
        # The standby also carries MirrorMaker's own bookkeeping: heartbeats, and the
        # checkpoints that make a failover land somewhere sensible.
        cli "$STANDBY" kafka-topics.sh --list | grep -v '^__' || true
        echo "--- records ---"
        printf 'primary  %-24s %s\n' "$TOPIC" "$(count "$PRIMARY" "$TOPIC")"
        printf 'standby  %-24s %s\n' "$MIRRORED" "$(count "$STANDBY" "$MIRRORED")"
        ;;

    verify)
        before_primary=$(count "$PRIMARY" "$TOPIC")
        before_standby=$(count "$STANDBY" "$MIRRORED")
        records=${RECORDS:-20}

        echo "producing $records records into $TOPIC on the primary"
        i=0
        while [ "$i" -lt "$records" ]; do
            i=$((i + 1))
            printf 'mirror-%s:record %s\n' "$i" "$i"
        done | docker run --rm -i --network "$NETWORK" "$IMAGE" \
            /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$PRIMARY" \
            --topic "$TOPIC" --reader-property parse.key=true \
            --reader-property key.separator=: >/dev/null 2>&1

        waited=0
        while :; do
            now=$(count "$STANDBY" "$MIRRORED")
            [ "$((now - before_standby))" -ge "$records" ] && break
            waited=$((waited + 3))
            if [ "$waited" -gt 120 ]; then
                echo "only $((now - before_standby)) of $records arrived within ${waited}s" >&2
                break
            fi
            sleep 3
        done

        after_primary=$(count "$PRIMARY" "$TOPIC")
        after_standby=$(count "$STANDBY" "$MIRRORED")
        echo
        printf 'primary  %-24s %s -> %s\n' "$TOPIC" "$before_primary" "$after_primary"
        printf 'standby  %-24s %s -> %s\n' "$MIRRORED" "$before_standby" "$after_standby"
        echo "mirrored in ${waited}s"
        ;;

    failover-offsets)
        [ $# -eq 1 ] || { usage; exit 2; }
        # Offsets do not mean the same number in both clusters: the mirrored topic was
        # written by MirrorMaker, so record N sits at a different offset. What lands in
        # the standby is a translation, which is why a failing-over consumer restarts
        # near where it stopped rather than exactly there.
        echo "--- $1 in the primary ---"
        cli "$PRIMARY" kafka-consumer-groups.sh --describe --group "$1" || true
        echo "--- $1 as translated into the standby ---"
        cli "$STANDBY" kafka-consumer-groups.sh --describe --group "$1" || true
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
