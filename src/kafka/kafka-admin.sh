#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Operational recipes for the demo's Kafka, run against whichever brokers the
# demo currently has up. Each one is a thing Kafka: The Definitive Guide reaches
# for when inspecting or repairing a cluster.
#
#   ./src/kafka/kafka-admin.sh topics
#   ./src/kafka/kafka-admin.sh lag
#   ./src/kafka/kafka-admin.sh quota checkout 1024
#   ./src/kafka/kafka-admin.sh reset fraud-detection earliest
#
# Against compose.kafka-secure.yaml, set the credentials in the environment first:
#   KAFKA_SASL_MECHANISM=PLAIN KAFKA_SASL_USERNAME=admin \
#     KAFKA_SASL_PASSWORD=admin-secret ./src/kafka/kafka-admin.sh acls

set -eu

IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
TOPIC=${KAFKA_TOPIC:-orders}
DLQ_TOPIC=${KAFKA_TOPIC_DLQ:-$TOPIC.dlq}

usage() {
    cat <<'USAGE'
usage: kafka-admin.sh <command> [arguments]

  topics [topic...]            describe the demo topics and their non-default config,
                               or exactly the topics named
  unhealthy                    partitions that are under replicated, at min ISR, or
                               have no leader at all
  groups                       every consumer group, its state and its members
  lag [group]                  committed offset, log end offset and lag per partition
  reset <group> <position>     move a group's offsets; position is earliest, latest
                               or an ISO timestamp such as 2026-01-01T00:00:00.000
  offsets-save <group> <file>  write a group's current offsets to a CSV file
  offsets-load <group> <file>  put a group back on the offsets in that file
  group-delete <group>         forget a group entirely, offsets included
  config-set <topic> <k=v>...  override topic configuration while it is running
  config-unset <topic> <key>   drop an override and go back to the broker default
  config-show <topic|broker>   the overrides in effect, and what they inherit from
  partitions <count>           grow the orders topic to <count> partitions
  purge <topic>                delete every record currently in <topic>
  leaders                      elect the preferred leader for every partition
  reassign <topic> <brokers>   move a topic's replicas onto a broker list, with a
                               throttle; run it again to check on the move
  peek <topic> [count]         read records without joining a consumer group, with
                               partition, offset, timestamp and key; gives up after
                               PEEK_TIMEOUT_MS (10s) rather than waiting forever
  acls                         every ACL the cluster is enforcing
  acls-grant                   least privilege for the demo's three Kafka clients
  acls-revoke                  take those grants away again
  quota <client-id> <bytes>    throttle a client to <bytes>/s of produce traffic
  quota-clear <client-id>      remove that throttle
  quotas                       list the quotas in effect
USAGE
}

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

# Brokers are found by their compose SERVICE label, not by a name prefix.
#
# A prefix match is wrong the moment the compose project is itself called "kafka",
# which it is whenever the fork is cloned under its own name: the scale overlay drops
# container_name so replicas can exist, compose then names them <project>-<service>-<n>
# -- kafka-accounting-1, kafka-fraud-detection-1 -- and every one of them matched
# `name=^kafka`. The tools were handed consumers as bootstrap servers and warned about
# each in turn, which is noise at best and a misleading failure when the real broker is
# the one that is down.
#
# The broker services are kafka (compose.yaml) and kafka-2 / kafka-3 (the cluster
# overlay). Labels are exact, so scaled replicas of anything else cannot be mistaken
# for one.
BROKERS=$(for service in kafka kafka-2 kafka-3; do
    docker ps --filter "label=com.docker.compose.service=$service" \
        --filter "status=running" --format '{{.Names}}'
done | sort)

# A broker started outside compose has no such label, so fall back to an exact name
# match before giving up -- the labs and the reliability harness run brokers that way.
[ -n "$BROKERS" ] && [ -n "$(printf '%s' "$BROKERS" | tr -d '[:space:]')" ] || BROKERS=$(
    docker ps --filter "name=^kafka$" --filter "status=running" --format '{{.Names}}')

[ -n "$BROKERS" ] || { echo "no running kafka container found; start the demo first" >&2; exit 1; }
NETWORK=$(docker inspect "$(echo "$BROKERS" | head -1)" \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')
BOOTSTRAP=$(echo "$BROKERS" | sed 's/$/:9092/' | paste -sd, -)

# Credentials for the tools, when the cluster wants them.
#
# Every command here needs them once compose.kafka-secure.yaml is in use, and a client
# that offers none does not get an error: the SASL handshake simply never completes and
# the tool sits there until it times out. So this is written once and passed to
# everything.
COMMAND_CONFIG=""
CONFIG_MOUNT=""
if [ -n "${KAFKA_SASL_MECHANISM:-}" ]; then
    conf=$(mktemp)
    trap 'rm -f "$conf"' EXIT
    {
        printf 'security.protocol=%s\n' \
            "$([ "${KAFKA_TLS_ENABLED:-false}" = true ] && echo SASL_SSL || echo SASL_PLAINTEXT)"
        printf 'sasl.mechanism=%s\n' "$KAFKA_SASL_MECHANISM"
        case $KAFKA_SASL_MECHANISM in
            PLAIN) module=org.apache.kafka.common.security.plain.PlainLoginModule ;;
            *) module=org.apache.kafka.common.security.scram.ScramLoginModule ;;
        esac
        printf 'sasl.jaas.config=%s required username="%s" password="%s";\n' \
            "$module" "${KAFKA_SASL_USERNAME:-admin}" "${KAFKA_SASL_PASSWORD:-admin-secret}"
        # With TLS the client also has to trust whoever answers. The truststore
        # holds the CA, so one file serves every broker, and the multi-node
        # certificates put the advertised name in the SAN -- without that, this
        # fails as a handshake error rather than as a name mismatch.
        if [ "${KAFKA_TLS_ENABLED:-false}" = true ]; then
            printf 'ssl.truststore.location=/tmp/truststore.jks\n'
            printf 'ssl.truststore.password=%s\n' "${KAFKA_SSL_STORE_PASSWORD:-kafka-store-secret}"
        fi
    } > "$conf"
    chmod a+r "$conf"
    COMMAND_CONFIG="--command-config /tmp/command.properties"
    CONFIG_MOUNT="-v $conf:/tmp/command.properties:ro"
    if [ "${KAFKA_TLS_ENABLED:-false}" = true ]; then
        TRUSTSTORE=${KAFKA_TRUSTSTORE:-./secrets/kafka-multinode/truststore.jks}
        if [ ! -r "$TRUSTSTORE" ]; then
            echo "KAFKA_TLS_ENABLED=true but $TRUSTSTORE is not readable." >&2
            echo "Point KAFKA_TRUSTSTORE at the one multinode-certs.sh wrote." >&2
            exit 1
        fi
        CONFIG_MOUNT="$CONFIG_MOUNT -v $(cd "$(dirname "$TRUSTSTORE")" && pwd)/$(basename "$TRUSTSTORE"):/tmp/truststore.jks:ro"
    fi
fi

# Runs a Kafka CLI tool in a throwaway container on the broker network.
kafka_cli() {
    tool=$1
    shift
    # shellcheck disable=SC2086
    docker run --rm --network "$NETWORK" $CONFIG_MOUNT "$IMAGE" \
        "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" $COMMAND_CONFIG "$@" 2>/dev/null
}

# Runs a Kafka CLI tool with a file mounted into the throwaway container, for the
# tools that take their input or write their output as a file.
#
# Unlike kafka_cli this does not discard stderr. These tools refuse work for
# reasons worth reading -- a replication factor that cannot be reached, a plan that
# does not parse -- and swallowing that turns a refusal into a command that appears
# to do nothing at all.
kafka_cli_file() {
    hostfile=$1
    tool=$2
    shift 2
    chmod a+r "$hostfile" 2>/dev/null || true
    # shellcheck disable=SC2086
    docker run --rm --network "$NETWORK" -v "$hostfile:/tmp/arg.json:ro" $CONFIG_MOUNT "$IMAGE" \
        "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" $COMMAND_CONFIG "$@"
}

case $COMMAND in
    topics)
        # No arguments describes the demo's own two topics, which is the common case.
        # Named arguments describe exactly those instead: the labs create topics of
        # their own -- Kafka Streams changelogs and repartition topics above all -- and
        # checking one's replication factor should not require reaching past this tool.
        if [ $# -eq 0 ]; then
            set -- "$TOPIC" "$DLQ_TOPIC"
        fi
        for name in "$@"; do
            kafka_cli kafka-topics.sh --describe --topic "$name"
            # A topic config counts as non-default when it was set explicitly or
            # inherited a broker override, which is what is worth reviewing.
            kafka_cli kafka-configs.sh --entity-type topics --entity-name "$name" --describe
            echo
        done
        ;;

    unhealthy)
        # Three questions worth asking before anything else, and the answer to all
        # three is usually nothing at all, which is the point.
        echo "--- under replicated ---"
        kafka_cli kafka-topics.sh --describe --under-replicated-partitions
        echo "--- at min ISR (one more failure stops writes) ---"
        kafka_cli kafka-topics.sh --describe --at-min-isr-partitions
        echo "--- no leader, so neither readable nor writable ---"
        kafka_cli kafka-topics.sh --describe --unavailable-partitions
        ;;

    groups)
        # --state adds what the group is doing; a group Stable with no members is a
        # group whose consumers have all gone away but whose offsets remain.
        kafka_cli kafka-consumer-groups.sh --describe --all-groups --state
        echo
        kafka_cli kafka-consumer-groups.sh --describe --all-groups --members
        ;;

    lag)
        if [ $# -ge 1 ]; then
            kafka_cli kafka-consumer-groups.sh --describe --group "$1"
        else
            for group in $(kafka_cli kafka-consumer-groups.sh --list); do
                kafka_cli kafka-consumer-groups.sh --describe --group "$group"
                echo
            done
        fi
        ;;

    reset)
        [ $# -eq 2 ] || { usage; exit 2; }
        # Kafka refuses this while the group has members, because a live consumer
        # would overwrite the new offsets from the position it already holds.
        case $2 in
            earliest) position="--to-earliest" ;;
            latest) position="--to-latest" ;;
            *) position="--to-datetime $2" ;;
        esac
        echo "Stop the consumers in group $1 first, Kafka rejects this while they are running."
        # shellcheck disable=SC2086
        kafka_cli kafka-consumer-groups.sh --group "$1" --topic "$TOPIC" \
            --reset-offsets $position --execute
        ;;

    offsets-save)
        [ $# -eq 2 ] || { usage; exit 2; }
        # --dry-run with --export is how a rollback point is taken before moving a
        # group anywhere: it prints the CSV rather than applying anything.
        #
        # It still needs the group to be inactive. --dry-run only means "do not apply",
        # not "do not check", and the tool refuses an active group either way -- so the
        # rollback point has to be taken AFTER the consumers stop, not before.
        kafka_cli kafka-consumer-groups.sh --group "$1" --topic "$TOPIC" \
            --reset-offsets --to-current --dry-run --export > "$2"

        # The export is validated rather than trusted. On an active group the tool
        # writes its refusal to STDOUT and exits 0, so the "rollback point" becomes a
        # file containing an error message, and a naive line count calls that success.
        # The next thing to read it is a rollback that has already destroyed what it
        # was meant to restore -- so a save that did not save must fail here, loudly.
        if ! grep -qE '^[^,]+,[0-9]+,[0-9]+$' "$2"; then
            echo "offsets-save captured no offsets for group $1." >&2
            if grep -qi 'inactive' "$2"; then
                echo "The group still has members. Stop its consumers first:" >&2
                echo "  docker compose stop <service>   # SIGTERM; the group empties in seconds" >&2
                echo "Then run offsets-save again, and only then reset." >&2
            else
                echo "What the tool wrote instead:" >&2
                sed 's/^/  /' "$2" >&2
            fi
            rm -f "$2"
            exit 1
        fi
        echo "saved $(grep -c . "$2") offsets to $2"
        ;;

    offsets-load)
        [ $# -eq 2 ] || { usage; exit 2; }
        [ -f "$2" ] || { echo "no such file: $2" >&2; exit 1; }
        echo "Stop the consumers in group $1 first, Kafka rejects this while they are running."
        kafka_cli_file "$(cd "$(dirname "$2")" && pwd)/$(basename "$2")" \
            kafka-consumer-groups.sh --group "$1" \
            --reset-offsets --from-file /tmp/arg.json --execute
        ;;

    group-delete)
        [ $# -eq 1 ] || { usage; exit 2; }
        # The offsets go with it, so a group recreated under the same name starts from
        # auto.offset.reset rather than where it left off.
        kafka_cli kafka-consumer-groups.sh --delete --group "$1"
        ;;

    config-set)
        [ $# -ge 2 ] || { usage; exit 2; }
        topic=$1
        shift
        # kafka-configs.sh rather than kafka-topics.sh --alter: the topics tool can
        # still change configuration but the book calls it the fragile way to do it.
        kafka_cli kafka-configs.sh --alter --entity-type topics --entity-name "$topic" \
            --add-config "$(printf '%s,' "$@" | sed 's/,$//')"
        kafka_cli kafka-configs.sh --describe --entity-type topics --entity-name "$topic"
        ;;

    config-unset)
        [ $# -eq 2 ] || { usage; exit 2; }
        kafka_cli kafka-configs.sh --alter --entity-type topics --entity-name "$1" \
            --delete-config "$2"
        kafka_cli kafka-configs.sh --describe --entity-type topics --entity-name "$1"
        ;;

    config-show)
        [ $# -eq 1 ] || { usage; exit 2; }
        # synonyms is the useful half of the output: it names every level the value
        # could have come from, so an override is distinguishable from a default.
        if [ "$1" = broker ]; then
            for id in $(kafka_cli kafka-broker-api-versions.sh 2>/dev/null \
                    | sed -n 's/^.*id: \([0-9]*\).*$/\1/p' | sort -u); do
                kafka_cli kafka-configs.sh --describe --entity-type brokers --entity-name "$id"
            done
        else
            kafka_cli kafka-configs.sh --describe --entity-type topics --entity-name "$1"
        fi
        ;;

    partitions)
        [ $# -eq 1 ] || { usage; exit 2; }
        echo "Records already on $TOPIC keep their partition, so keys written before"
        echo "this point may not hash to where they would land now."
        kafka_cli kafka-topics.sh --alter --topic "$TOPIC" --partitions "$1"
        kafka_cli kafka-topics.sh --describe --topic "$TOPIC"
        ;;

    purge)
        [ $# -eq 1 ] || { usage; exit 2; }
        offsets=$(kafka_cli kafka-get-offsets.sh --topic "$1" \
            | awk -F: 'NF == 3 {printf "%s{\"topic\":\"%s\",\"partition\":%s,\"offset\":%s}", sep, $1, $2, $3; sep = ","}')
        [ -n "$offsets" ] || { echo "topic $1 has no partitions" >&2; exit 1; }
        workdir=$(mktemp -d)
        trap 'rm -rf "$workdir"' EXIT
        printf '{"partitions":[%s],"version":1}' "$offsets" > "$workdir/purge.json"
        chmod a+r "$workdir/purge.json"
        docker run --rm --network "$NETWORK" -v "$workdir/purge.json:/tmp/purge.json:ro" "$IMAGE" \
            /opt/kafka/bin/kafka-delete-records.sh --bootstrap-server "$BOOTSTRAP" \
            --offset-json-file /tmp/purge.json 2>/dev/null
        ;;

    leaders)
        # The tool says nothing when every partition already has its preferred
        # leader, so show where leadership ended up either way.
        kafka_cli kafka-leader-election.sh --election-type PREFERRED --all-topic-partitions || true
        for name in "$TOPIC" "$DLQ_TOPIC"; do
            kafka_cli kafka-topics.sh --describe --topic "$name" | grep 'Partition:'
        done
        ;;

    reassign)
        [ $# -eq 2 ] || { usage; exit 2; }

        # --generate keeps the topic's replication factor, so a shorter broker list is
        # rejected outright rather than reducing it. Changing the replication factor
        # means writing the plan by hand, which is deliberately not what this does.
        factor=$(kafka_cli kafka-topics.sh --describe --topic "$1" \
            | sed -n 's/.*ReplicationFactor: \([0-9]*\).*/\1/p' | head -1)
        wanted=$(printf '%s' "$2" | tr ',' '\n' | grep -c .)
        [ -n "$factor" ] || { echo "no such topic: $1" >&2; exit 1; }
        if [ "$wanted" -lt "$factor" ]; then
            echo "$1 has replication factor $factor, so the broker list needs at least" >&2
            echo "$factor entries. Reassignment moves replicas; it does not remove them." >&2
            exit 2
        fi

        workdir=$(mktemp -d)
        trap 'rm -rf "$workdir"' EXIT
        printf '{"topics":[{"topic":"%s"}],"version":1}' "$1" > "$workdir/topics.json"

        # Three steps, and the middle one is the only one that changes anything:
        # propose, execute, then verify. The proposal is printed rather than applied
        # straight away because it is also the rollback plan.
        kafka_cli_file "$workdir/topics.json" kafka-reassign-partitions.sh \
            --topics-to-move-json-file /tmp/arg.json --broker-list "$2" --generate \
            > "$workdir/proposal.txt"

        sed -n '/Current partition replica assignment/,/^$/p' "$workdir/proposal.txt" \
            | grep '^{' > "$workdir/rollback.json" || true
        sed -n '/Proposed partition reassignment/,$p' "$workdir/proposal.txt" \
            | grep '^{' > "$workdir/plan.json" || true
        [ -s "$workdir/plan.json" ] || { cat "$workdir/proposal.txt"; exit 1; }

        echo "rolling back would mean re-running this with:"
        cat "$workdir/rollback.json"
        echo

        # Reassignment copies whole partitions between brokers, so it competes with
        # live traffic for network and page cache. The throttle is not optional on a
        # cluster anyone is using.
        kafka_cli_file "$workdir/plan.json" kafka-reassign-partitions.sh \
            --reassignment-json-file /tmp/arg.json --throttle "${KAFKA_REASSIGN_THROTTLE:-10485760}" --execute
        echo
        kafka_cli_file "$workdir/plan.json" kafka-reassign-partitions.sh \
            --reassignment-json-file /tmp/arg.json --verify
        ;;

    peek)
        [ $# -ge 1 ] || { usage; exit 2; }
        # No --group, so this reads without joining one and cannot move anybody's
        # committed offsets. The records are protobuf, so print them as hex.
        #
        # Partition and timestamp are printed as well as the key, because the questions
        # that bring anyone here are usually about those. Whether two topics are
        # co-partitioned is a question about the partition a key landed in, and whether a
        # stream-table join will see its table row in time is a question about record
        # timestamps -- neither is answerable from the key and the value alone.
        #
        # --timeout-ms matters more than it looks. Without it, --max-messages blocks
        # until that many records arrive, so peeking a topic that holds fewer simply
        # hangs -- and an empty topic hangs forever, which reads as a broken command
        # rather than as the answer it actually is. With it, the command returns what
        # there is. The timeout is per record, not for the call: a topic with records
        # prints them immediately and only the wait for the one that never comes costs
        # anything. The exit status is non-zero when it times out, which is not a
        # failure here, so it is swallowed.
        kafka_cli kafka-console-consumer.sh --topic "$1" --from-beginning \
            --max-messages "${2:-5}" --timeout-ms "${PEEK_TIMEOUT_MS:-10000}" \
            --formatter-property print.key=true --formatter-property print.offset=true \
            --formatter-property print.partition=true \
            --formatter-property print.timestamp=true \
            --value-deserializer org.apache.kafka.common.serialization.BytesDeserializer \
            || true
        ;;

    acls)
        # Nothing listed while an authorizer is configured means nothing is permitted,
        # not that everything is.
        kafka_cli kafka-acls.sh --list
        ;;

    acls-grant|acls-revoke)
        if [ "$COMMAND" = acls-grant ]; then verb=--add; else verb=--remove; fi
        # --remove prompts for confirmation, which there is nobody to give here.
        [ "$verb" = --add ] || set -- --force

        # --producer and --consumer are shorthands: --producer is Write plus Describe
        # on the topic (plus Create on the cluster when idempotence is on), --consumer
        # is Read plus Describe on the topic and Read on the group. Spelling out the
        # operations by hand is where least privilege goes wrong.
        #
        # checkout provisions the topics as well as writing to them, so it needs Create
        # and DescribeConfigs, which no shorthand covers.
        kafka_cli kafka-acls.sh $verb "$@" --producer --topic "$TOPIC" --allow-principal User:checkout
        kafka_cli kafka-acls.sh $verb "$@" --operation Create --operation DescribeConfigs \
            --topic "$TOPIC" --topic "$DLQ_TOPIC" --allow-principal User:checkout
        kafka_cli kafka-acls.sh $verb "$@" --operation Create --cluster --allow-principal User:checkout

        # Both consumers read orders under their own group, and both dead letter what
        # they cannot parse, so each also writes to the DLQ topic.
        kafka_cli kafka-acls.sh $verb "$@" --consumer --topic "$TOPIC" --group accounting \
            --allow-principal User:accounting
        kafka_cli kafka-acls.sh $verb "$@" --producer --topic "$DLQ_TOPIC" \
            --allow-principal User:accounting
        kafka_cli kafka-acls.sh $verb "$@" --consumer --topic "$TOPIC" --group fraud-detection \
            --allow-principal User:frauddetection
        kafka_cli kafka-acls.sh $verb "$@" --producer --topic "$DLQ_TOPIC" \
            --allow-principal User:frauddetection
        ;;

    quota)
        [ $# -eq 2 ] || { usage; exit 2; }
        kafka_cli kafka-configs.sh --alter --add-config "producer_byte_rate=$2" \
            --entity-type clients --entity-name "$1"
        echo "Watch produce-throttle-time-avg on client $1 to see the broker delaying it."
        ;;

    quota-clear)
        [ $# -eq 1 ] || { usage; exit 2; }
        kafka_cli kafka-configs.sh --alter --delete-config producer_byte_rate \
            --entity-type clients --entity-name "$1"
        ;;

    quotas)
        kafka_cli kafka-configs.sh --describe --entity-type clients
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
