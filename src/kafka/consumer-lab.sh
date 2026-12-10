#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Drives the multi-threaded consumer lab.
#
#   ./src/kafka/consumer-lab.sh topics             create the lab's topics
#   ./src/kafka/consumer-lab.sh seed [n] [keys]    write n records (default 300 over 30 keys)
#   ./src/kafka/consumer-lab.sh run <model>        thread-per-consumer | naive-pool | multi-threaded
#   ./src/kafka/consumer-lab.sh commits [scenario]  offset | autocommit | earlycommit |
#                                                  cost | backwards | specific | all
#   ./src/kafka/consumer-lab.sh logs               follow the running lab
#   ./src/kafka/consumer-lab.sh verify [group]     duplicates and losses for a group's run
#   ./src/kafka/consumer-lab.sh lag [group]        consumer lag
#   ./src/kafka/consumer-lab.sh reset [group]      wipe the input, processed and offset state
#   ./src/kafka/consumer-lab.sh build [args...]    (re)build the lab image after a code change
#
# Needs compose.kafka-consumer.yaml to be up. See src/kafka/MULTI-THREADED-CONSUMER.en.md
# for the experiments and the numbers each one should produce.

set -eu

IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
BROKER_CONTAINER=${KAFKA_CONTAINER:-kafka}
BOOTSTRAP=${KAFKA_ADDR:-kafka:9092}
PARTITIONS=${CONSUMER_LAB_PARTITIONS:-3}

INPUT=${CONSUMER_LAB_TOPIC:-consumer-lab.input}
# One partition on purpose: the commit scenarios print offsets, and an offset that is
# also a record number is the difference between a table you can read and one you cannot.
COMMITS=${CONSUMER_LAB_COMMITS_TOPIC:-consumer-lab.commits}
PROCESSED=${CONSUMER_LAB_PROCESSED_TOPIC:-consumer-lab.processed}
DLQ=${CONSUMER_LAB_DLQ_TOPIC:-consumer-lab.dlq}
GROUP=${CONSUMER_LAB_GROUP:-consumer-lab}

MODELS="thread-per-consumer naive-pool multi-threaded"
COMMIT_SCENARIOS="offset autocommit earlycommit cost backwards specific all"
# Two of them kill the JVM mid-run to show what an uncommitted offset costs, so they
# come in two container runs that have to agree on a run id.
TWO_PHASE="autocommit earlycommit"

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
    sed -n '6,19p' "$0" | sed 's/^# \{0,1\}//'
}

# The demo's own default file set plus the lab overlay. Matching the running demo
# matters even though every call below names a service explicitly: a narrower file set
# resolves other services differently, and one stray `up` without a service name would
# recreate them stripped of whatever the missing overlays contributed.
compose() {
    docker compose --env-file .env --env-file .env.override \
        -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
        -f compose.extras.yaml -f compose.kafka-consumer.yaml "$@"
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
        # `make build service=consumer-lab` fails with "no such service": the build
        # target's file set does not include compose.kafka-consumer.yaml. This builds
        # it with the overlay in place. Do it after changing the lab's Kotlin, since
        # seed/run only build the image when it is missing, never when it is stale.
        # Extra arguments pass through, e.g. `build --no-cache`.
        echo "building the consumer-lab image"
        compose build "$@" consumer-lab
        echo "built; run a model with: $0 run <model>"
        ;;

    topics)
        # The input topic's partition count is the ceiling on the article's model: it
        # runs one task per partition, so three partitions means at most three threads
        # doing work no matter how large the pool is.
        cli kafka-topics.sh --create --if-not-exists --topic "$INPUT" \
            --partitions "$PARTITIONS" --replication-factor 1 >/dev/null 2>&1 \
            && echo "created $INPUT ($PARTITIONS partitions)" || echo "exists  $INPUT"
        # One partition each: these are read start-to-finish by the verify step, and
        # spreading them would only make that read need ordering it does not have.
        for topic in "$PROCESSED" "$DLQ"; do
            cli kafka-topics.sh --create --if-not-exists --topic "$topic" \
                --partitions 1 --replication-factor 1 >/dev/null 2>&1 \
                && echo "created $topic (1 partition)" || echo "exists  $topic"
        done
        ;;

    seed)
        count=${1:-300}
        keys=${2:-30}
        compose run --rm --no-deps consumer-lab seed "$count" "$keys"
        ;;

    run)
        [ $# -ge 1 ] || { echo "usage: consumer-lab.sh run <model>" >&2; echo "models: $MODELS" >&2; exit 2; }
        model=$1
        shift
        case " $MODELS " in
            *" $model "*) ;;
            *) echo "unknown model: $model" >&2; echo "models: $MODELS" >&2; exit 2 ;;
        esac
        echo "starting the $model model"
        # --no-deps matters more than it looks. Without it, --force-recreate recreates
        # the kafka container this lab depends on, and the broker keeps its log
        # directory inside the container, so every topic and every record in the demo
        # is destroyed. The lab needs a running broker, not a new one.
        CONSUMER_LAB_MODEL=$model compose up --detach --force-recreate --no-deps consumer-lab
        echo
        echo "following the log; Ctrl-C stops watching, not the lab"
        sleep 2
        compose logs --follow --tail 200 consumer-lab
        ;;

    commits)
        scenario=${1:-all}
        case " $COMMIT_SCENARIOS " in
            *" $scenario "*) ;;
            *) echo "unknown commit scenario: $scenario" >&2
               echo "scenarios: $COMMIT_SCENARIOS" >&2; exit 2 ;;
        esac

        # The commit scenarios need their own one-partition topic; the threading
        # models' input has three and would make every printed offset ambiguous.
        cli kafka-topics.sh --create --if-not-exists --topic "$COMMITS" \
            --partitions 1 --replication-factor "${CONSUMER_LAB_REPLICATION_FACTOR:-1}" \
            >/dev/null 2>&1 || true

        list=$scenario
        [ "$scenario" = all ] && list="offset autocommit earlycommit cost backwards specific"

        for one in $list; do
            # A fresh id per scenario: it names the groups, tags the seeded records, and
            # is how the check phase finds what the crash phase managed to process.
            # Short: it ends up inside a group name that the output prints.
            run_id=$(date +%s | tail -c 6)-$$
            export CONSUMER_LAB_COMMITS_RUN="$run_id"
            two_phase=no
            for t in $TWO_PHASE; do [ "$one" = "$t" ] && two_phase=yes; done

            if [ "$two_phase" = yes ]; then
                compose run --rm --no-deps consumer-lab commits "$one" crash || true
                echo
                compose run --rm --no-deps consumer-lab commits "$one" check
            else
                compose run --rm --no-deps consumer-lab commits "$one"
            fi
            echo
        done
        ;;

    logs)
        compose logs --follow --tail 200 consumer-lab
        ;;

    lag)
        group=${1:-$GROUP}
        cli kafka-consumer-groups.sh --describe --group "$group" 2>/dev/null
        ;;

    verify)
        group=${1:-$GROUP}

        # What was supposed to be done comes from the input topic. Deriving it from the
        # processed records instead cannot see a record that was never processed, which
        # is exactly the failure being looked for.
        expected=$(cli kafka-get-offsets.sh --topic "$INPUT" 2>/dev/null \
            | awk -F: '{total += $3} END {print total + 0}')

        # Lag is what separates "not done yet" from "gone". A record that was never
        # processed but whose offset was never committed is still waiting and will be
        # read on the next run. A record that was never processed and whose offset was
        # committed is lost: nothing will ever read it again.
        lag=$(cli kafka-consumer-groups.sh --describe --group "$group" 2>/dev/null \
            | awk '$6 ~ /^[0-9]+$/ {total += $6} END {print total + 0}')

        echo "group $group, input $INPUT, processed $PROCESSED"
        cli kafka-console-consumer.sh --topic "$PROCESSED" --from-beginning \
            --timeout-ms "${CONSUMER_LAB_VERIFY_TIMEOUT_MS:-15000}" \
            --property print.key=true --property key.separator=' ' 2>/dev/null \
        | awk -v expected="$expected" -v lag="$lag" '
            # key is "<topic>-<partition>", value is "<offset> <model> <instance>".
            # Matched strictly rather than counting lines: the console consumer also
            # writes option-deprecation notices to stdout, and one of those otherwise
            # counts as a phantom partition and shifts every total by one.
            $1 !~ /-[0-9]+$/ { next }
            $2 !~ /^[0-9]+$/ { next }
            { total++; seen[$1 "/" $2]++ }
            END {
                distinct = 0
                for (k in seen) distinct++
                lost = expected - distinct - lag
                printf "  in the input topic : %d\n", expected
                printf "  processed (writes) : %d\n", total
                printf "  distinct records   : %d\n", distinct
                printf "  duplicates         : %d\n", total - distinct
                printf "  still pending (lag): %d\n", lag
                printf "  LOST               : %d\n", lost
                if (lost > 0)
                    print "\n  Records whose offsets were committed without being processed."
                if (total - distinct > 0 && lost <= 0)
                    print "\n  At-least-once held: work was repeated, nothing was dropped."
            }'
        ;;

    reset)
        group=${1:-$GROUP}
        compose stop consumer-lab >/dev/null 2>&1 || true
        compose rm -f consumer-lab >/dev/null 2>&1 || true
        cli kafka-consumer-groups.sh --delete --group "$group" >/dev/null 2>&1 || true
        for topic in "$INPUT" "$PROCESSED" "$DLQ" "$COMMITS"; do
            cli kafka-topics.sh --delete --topic "$topic" >/dev/null 2>&1 || true
        done
        # Every commit scenario makes a group of its own, named for its run, so they
        # accumulate across runs even though nothing else does.
        cli kafka-consumer-groups.sh --list 2>/dev/null \
            | grep "^consumer-lab\.commits\." \
            | while read -r stale; do
                cli kafka-consumer-groups.sh --delete --group "$stale" >/dev/null 2>&1 || true
            done
        # Deletion is asynchronous; recreating too soon gets the topic that is on its
        # way out rather than a new one.
        sleep 3
        "$0" topics
        echo "reset $group; seed it again with: $0 seed"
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
