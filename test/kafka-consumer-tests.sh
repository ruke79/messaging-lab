#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Runs the threading-model experiments from src/kafka/MULTI-THREADED-CONSUMER.en.md and
# checks that each one still behaves the way the article says it does. Every scenario
# measures something rather than asserting it: the numbers it compares are printed, so
# a change in behaviour is visible and not just a failed test.
#
#   ./test/kafka-consumer-tests.sh              run everything
#   ./test/kafka-consumer-tests.sh --list       what the scenarios are
#   ./test/kafka-consumer-tests.sh models       run one
#
# Needs a running broker (`make start` or ./test/demo-up.sh) and the lab image. The
# overlay is not part of the demo's default file set, so the image is built through it:
#   docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-consumer.yaml \
#       build consumer-lab
#
# Scratch topics and groups named consumer-test-* are created and deleted; the demo's
# own `orders` is never written to or read from. Nothing here pauses or restarts the
# broker, so the demo keeps running throughout.
#
# The whole set takes about eight minutes: several scenarios have to wait out a commit
# interval or a poll timeout, and those waits are the measurement.

set -eu

BROKER_CONTAINER=${KAFKA_CONTAINER:-kafka}
BOOTSTRAP=${KAFKA_ADDR:-kafka:9092}
PREFIX=consumer-test
INPUT="$PREFIX.input"
PARTITIONS=3
RECORDS=300

passed=0
failed=0

pass() { printf '  \033[32mPASS\033[0m  %s\n' "$1"; passed=$((passed + 1)); }
fail() { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; failed=$((failed + 1)); }
info() { printf '        %s\n' "$1"; }
head2() { printf '\n\033[1m%s\033[0m\n' "$1"; }

# Reads a variable the way compose does, so the image tag matches whatever the demo
# actually built rather than a name hard-coded here.
env_value() {
    value=""
    for file in .env .env.override; do
        [ -f "$file" ] || continue
        line=$(grep -E "^$1=" "$file" | tail -1 || true)
        [ -n "$line" ] && value=${line#*=}
    done
    printf '%s' "$value"
}

LAB_IMAGE=${CONSUMER_LAB_IMAGE:-$(env_value IMAGE_NAME):$(env_value DEMO_VERSION)-consumer-lab}

NETWORK=$(docker inspect "$BROKER_CONTAINER" \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' 2>/dev/null || true)

containers=""

kafka() {
    tool=$1
    shift
    docker exec "$BROKER_CONTAINER" "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@"
}

on_exit() {
    for c in $containers; do
        docker rm -f "$c" >/dev/null 2>&1 || true
    done
    for suffix in input processed dlq; do
        kafka kafka-topics.sh --delete --topic "$PREFIX.$suffix" >/dev/null 2>&1 || true
    done
    for group in $(kafka kafka-consumer-groups.sh --list 2>/dev/null | grep "^$PREFIX" || true); do
        kafka kafka-consumer-groups.sh --delete --group "$group" >/dev/null 2>&1 || true
    done
}
trap on_exit EXIT INT TERM

# Both helpers take environment flags only, never a command. The model is selected with
# CONSUMER_LAB_MODEL rather than an argument so that nothing has to be appended after
# the image name -- getting that order wrong turns the command into a docker flag, and
# docker's complaint does not say so.
lab_run() {
    name="$PREFIX-run-$$"
    containers="$containers $name"
    docker run --rm --name "$name" --network "$NETWORK" \
        -e "KAFKA_ADDR=$BOOTSTRAP" -e "CONSUMER_LAB_TOPIC=$INPUT" "$@" \
        "$LAB_IMAGE" 2>&1
    containers=$(printf '%s' "$containers" | sed "s| $name||")
}

lab_start() {
    name=$1
    shift
    containers="$containers $name"
    docker run --detach --name "$name" --network "$NETWORK" \
        -e "KAFKA_ADDR=$BOOTSTRAP" -e "CONSUMER_LAB_TOPIC=$INPUT" "$@" \
        "$LAB_IMAGE" >/dev/null
}

seed_input() {
    docker run --rm --network "$NETWORK" \
        -e "KAFKA_ADDR=$BOOTSTRAP" -e "CONSUMER_LAB_TOPIC=$INPUT" \
        "$LAB_IMAGE" seed "$RECORDS" 30 >/dev/null 2>&1
}

# Pulls one field out of a FINAL line, e.g. `final_field "$out" maxPerPartition`.
final_field() {
    printf '%s\n' "$1" | awk -v key="$2" '
        /^FINAL/ { for (i = 1; i <= NF; i++) if (index($i, key "=") == 1) { print substr($i, length(key) + 2); exit } }'
}

# Duplicates and losses for one group, the same arithmetic consumer-lab.sh verify uses.
verify() {
    group=$1
    processed=$2
    expected=$(kafka kafka-get-offsets.sh --topic "$INPUT" 2>/dev/null \
        | awk -F: '{total += $3} END {print total + 0}')
    lag=$(kafka kafka-consumer-groups.sh --describe --group "$group" 2>/dev/null \
        | awk '$6 ~ /^[0-9]+$/ {total += $6} END {print total + 0}')
    kafka kafka-console-consumer.sh --topic "$processed" --from-beginning \
        --timeout-ms 15000 --property print.key=true --property key.separator=' ' 2>/dev/null \
    | awk -v expected="$expected" -v lag="$lag" '
        $1 !~ /-[0-9]+$/ { next }
        $2 !~ /^[0-9]+$/ { next }
        { total++; seen[$1 "/" $2]++ }
        END {
            distinct = 0
            for (k in seen) distinct++
            # written distinct duplicates pending lost
            printf "%d %d %d %d %d\n", total, distinct, total - distinct, lag, expected - distinct - lag
        }'
}

reset_topics() {
    for suffix in input processed dlq; do
        kafka kafka-topics.sh --delete --topic "$PREFIX.$suffix" >/dev/null 2>&1 || true
    done
    for group in $(kafka kafka-consumer-groups.sh --list 2>/dev/null | grep "^$PREFIX" || true); do
        kafka kafka-consumer-groups.sh --delete --group "$group" >/dev/null 2>&1 || true
    done
    # Topic deletion is asynchronous; recreating too soon gets the topic on its way out.
    sleep 3
    kafka kafka-topics.sh --create --topic "$INPUT" \
        --partitions "$PARTITIONS" --replication-factor 1 >/dev/null 2>&1
    for suffix in processed dlq; do
        kafka kafka-topics.sh --create --topic "$PREFIX.$suffix" \
            --partitions 1 --replication-factor 1 >/dev/null 2>&1
    done
    seed_input
}

# --- scenarios ---------------------------------------------------------------

scenario_models() {
    head2 "models: the same 300 records under all three threading models"
    reset_topics
    for model in thread-per-consumer naive-pool multi-threaded; do
        out=$(lab_run -e "CONSUMER_LAB_GROUP=$PREFIX-models-$model" \
            -e CONSUMER_LAB_TRACK=false -e "CONSUMER_LAB_STOP_AFTER=$RECORDS" \
            -e "CONSUMER_LAB_MODEL=$model")
        concurrency=$(final_field "$out" maxPerPartition)
        disorder=$(final_field "$out" outOfOrder)
        gap=$(final_field "$out" maxPollGapMs)
        rate=$(final_field "$out" rate)
        info "$model: rate=$rate maxPerPartition=$concurrency outOfOrder=$disorder maxPollGapMs=$gap"

        case $model in
            naive-pool)
                # The article's stated defect. If this ever stops happening the model
                # is no longer demonstrating what it is here to demonstrate.
                if [ "${concurrency:-0}" -gt 1 ]; then
                    pass "naive-pool processes a partition on $concurrency threads at once"
                else
                    fail "naive-pool showed no concurrent processing within a partition"
                fi
                ;;
            *)
                if [ "${concurrency:-0}" -eq 1 ] && [ "${disorder:-1}" -eq 0 ]; then
                    pass "$model kept one thread per partition and no reordering"
                else
                    fail "$model broke ordering: maxPerPartition=$concurrency outOfOrder=$disorder"
                fi
                ;;
        esac

        # The poll loop is free in both multi-threaded models and blocked in the
        # single-threaded one. That difference is the whole motivation.
        if [ "$model" = thread-per-consumer ]; then
            if [ "${gap:-0}" -gt 5000 ]; then
                pass "thread-per-consumer blocked the poll loop for ${gap}ms"
            else
                fail "expected a long poll gap, got ${gap}ms"
            fi
        else
            if [ "${gap:-99999}" -lt 2000 ]; then
                pass "$model kept the poll loop free (${gap}ms)"
            else
                fail "$model blocked the poll loop for ${gap}ms"
            fi
        fi
    done
}

scenario_poll_interval() {
    head2 "poll-interval: a batch that outlasts max.poll.interval.ms"
    reset_topics
    for model in thread-per-consumer multi-threaded; do
        log=$(mktemp)
        # 100 records a poll at about 125ms each is roughly 12s of work against a 10s
        # deadline. The single-threaded model cannot make that; the other never tries.
        timeout 60 docker run --rm --name "$PREFIX-poll-$model" --network "$NETWORK" \
            -e "KAFKA_ADDR=$BOOTSTRAP" -e "CONSUMER_LAB_TOPIC=$INPUT" \
            -e "CONSUMER_LAB_GROUP=$PREFIX-poll-$model" -e CONSUMER_LAB_TRACK=false \
            -e CONSUMER_LAB_MAX_POLL_RECORDS=100 \
            -e CONSUMER_LAB_MAX_POLL_INTERVAL_MS=10000 \
            -e CONSUMER_LAB_SESSION_TIMEOUT_MS=10000 \
            -e "CONSUMER_LAB_STOP_AFTER=$RECORDS" \
            -e "CONSUMER_LAB_MODEL=$model" "$LAB_IMAGE" >"$log" 2>&1 || true
        evictions=$(grep -c 'poll timeout has expired' "$log" || true)
        done_count=$(awk '/^FINAL/ {for (i=1;i<=NF;i++) if (index($i,"processed=")==1) print substr($i,11)}' "$log")
        info "$model: evictions=$evictions processed=${done_count:-incomplete}"
        rm -f "$log"

        if [ "$model" = thread-per-consumer ]; then
            if [ "${evictions:-0}" -gt 0 ]; then
                pass "thread-per-consumer was evicted for missing the poll deadline"
            else
                fail "expected an eviction and saw none"
            fi
        else
            if [ "${evictions:-0}" -eq 0 ] && [ -n "$done_count" ]; then
                pass "multi-threaded finished all $done_count records without an eviction"
            else
                fail "multi-threaded was evicted ($evictions times) or did not finish"
            fi
        fi
    done
}

scenario_pause() {
    head2 "pause: the article's model with and without KafkaConsumer.pause()"
    reset_topics
    for paused in true false; do
        out=$(lab_run -e "CONSUMER_LAB_GROUP=$PREFIX-pause-$paused" \
            -e CONSUMER_LAB_TRACK=false -e "CONSUMER_LAB_STOP_AFTER=$RECORDS" \
            -e "CONSUMER_LAB_PAUSE=$paused" -e CONSUMER_LAB_MAX_POLL_RECORDS=10 \
            -e CONSUMER_LAB_MODEL=multi-threaded)
        concurrency=$(final_field "$out" maxPerPartition)
        disorder=$(final_field "$out" outOfOrder)
        info "pause=$paused: maxPerPartition=$concurrency outOfOrder=$disorder"

        if [ "$paused" = true ]; then
            if [ "${concurrency:-0}" -eq 1 ] && [ "${disorder:-1}" -eq 0 ]; then
                pass "pause() held one task per partition"
            else
                fail "pause() did not hold ordering: maxPerPartition=$concurrency outOfOrder=$disorder"
            fi
        else
            if [ "${concurrency:-0}" -gt 1 ]; then
                pass "without pause() a partition ran on $concurrency threads at once"
            else
                fail "removing pause() changed nothing, so the run proves nothing"
            fi
        fi
    done
}

scenario_rebalance() {
    head2 "rebalance: a second instance joins, with and without the rebalance listener"
    for listener in true false; do
        reset_topics
        group="$PREFIX-rb-$listener"
        for instance in a b; do
            [ "$instance" = b ] && sleep 8    # long enough for a to be mid-batch
            lab_start "$PREFIX-rb-$listener-$instance" \
                -e "CONSUMER_LAB_GROUP=$group" \
                -e "CONSUMER_LAB_PROCESSED_TOPIC=$PREFIX.processed" \
                -e "CONSUMER_LAB_REBALANCE_LISTENER=$listener" \
                -e "CONSUMER_LAB_INSTANCE=$instance" \
                -e CONSUMER_LAB_MAX_POLL_RECORDS=50 \
                -e CONSUMER_LAB_MODEL=multi-threaded
        done
        sleep 45
        for instance in a b; do
            docker stop -t 12 "$PREFIX-rb-$listener-$instance" >/dev/null 2>&1 || true
        done
        set -- $(verify "$group" "$PREFIX.processed")
        duplicates=$3
        lost=$5
        info "rebalanceListener=$listener: duplicates=$duplicates lost=$lost"

        if [ "${lost:-1}" -ne 0 ]; then
            fail "rebalanceListener=$listener lost $lost records; at-least-once was broken"
        elif [ "$listener" = true ]; then
            if [ "${duplicates:-99}" -le 3 ]; then
                pass "the listener held duplicates to $duplicates across the rebalance"
            else
                fail "expected almost no duplicates with the listener, got $duplicates"
            fi
        else
            if [ "${duplicates:-0}" -gt 3 ]; then
                pass "without the listener the rebalance reprocessed $duplicates records"
            else
                fail "removing the listener changed nothing, so the run proves nothing"
            fi
        fi
        for instance in a b; do
            docker rm -f "$PREFIX-rb-$listener-$instance" >/dev/null 2>&1 || true
        done
    done
}

scenario_crash() {
    head2 "crash: SIGKILL with records in flight, then a restart"
    for model in naive-pool multi-threaded; do
        reset_topics
        group="$PREFIX-crash-$model"
        name="$PREFIX-crash-$model"
        # Half a second a record and a whole 300-record fetch per poll, so the pool is
        # still working long after auto commit has moved past the batch.
        start_args="-e CONSUMER_LAB_GROUP=$group
            -e CONSUMER_LAB_PROCESSED_TOPIC=$PREFIX.processed
            -e CONSUMER_LAB_PROCESSING_MS=500 -e CONSUMER_LAB_PROCESSING_JITTER_MS=0
            -e CONSUMER_LAB_MAX_POLL_RECORDS=300
            -e CONSUMER_LAB_MODEL=$model"
        # shellcheck disable=SC2086
        lab_start "$name" $start_args
        sleep 14
        docker kill "$name" >/dev/null 2>&1 || true   # no shutdown hook, no final commit
        docker rm -f "$name" >/dev/null 2>&1 || true
        # shellcheck disable=SC2086
        lab_start "$name" $start_args
        sleep 75
        docker stop -t 12 "$name" >/dev/null 2>&1 || true

        set -- $(verify "$group" "$PREFIX.processed")
        duplicates=$3
        pending=$4
        lost=$5
        info "$model: duplicates=$duplicates stillPending=$pending lost=$lost"

        if [ "$model" = naive-pool ]; then
            if [ "${lost:-0}" -gt 0 ]; then
                pass "naive-pool lost $lost records: their offsets were committed unprocessed"
            else
                fail "expected naive-pool to lose records and it lost none"
            fi
        else
            if [ "${lost:-1}" -eq 0 ]; then
                pass "multi-threaded lost nothing; it repeated $duplicates instead"
            else
                fail "multi-threaded lost $lost records; at-least-once was broken"
            fi
        fi
        docker rm -f "$name" >/dev/null 2>&1 || true
    done
}

scenario_retry() {
    head2 "retry: half the records fail and are retried until they succeed"
    reset_topics
    for model in thread-per-consumer multi-threaded; do
        log=$(mktemp)
        timeout 45 docker run --rm --name "$PREFIX-retry-$model" --network "$NETWORK" \
            -e "KAFKA_ADDR=$BOOTSTRAP" -e "CONSUMER_LAB_TOPIC=$INPUT" \
            -e "CONSUMER_LAB_GROUP=$PREFIX-retry-$model" -e CONSUMER_LAB_TRACK=false \
            -e CONSUMER_LAB_PROCESSING_MS=50 -e CONSUMER_LAB_PROCESSING_JITTER_MS=0 \
            -e CONSUMER_LAB_FAIL_RATE=0.5 -e CONSUMER_LAB_ON_ERROR=retry \
            -e CONSUMER_LAB_RETRY_BACKOFF_MS=4000 -e CONSUMER_LAB_MAX_POLL_RECORDS=5 \
            -e CONSUMER_LAB_MAX_POLL_INTERVAL_MS=10000 -e CONSUMER_LAB_SESSION_TIMEOUT_MS=10000 \
            -e "CONSUMER_LAB_MODEL=$model" "$LAB_IMAGE" >"$log" 2>&1 || true
        evictions=$(grep -c 'poll timeout has expired' "$log" || true)
        # The last report line, since the run is cut off rather than finishing.
        done_count=$(grep 'consumerlab -' "$log" | tail -1 \
            | awk '{for (i=1;i<=NF;i++) if (index($i,"processed=")==1) print substr($i,11)}')
        info "$model: evictions=$evictions processed=${done_count:-0} in 45s"
        rm -f "$log"

        if [ "$model" = thread-per-consumer ]; then
            if [ "${evictions:-0}" -gt 0 ]; then
                pass "retrying on the poll thread cost the group membership"
            else
                fail "expected an eviction while retrying on the poll thread"
            fi
        else
            if [ "${evictions:-0}" -eq 0 ]; then
                pass "retrying off the poll thread kept the membership"
            else
                fail "multi-threaded was evicted $evictions times while retrying"
            fi
        fi
    done
}

scenario_executors() {
    head2 "executors: the same $RECORDS records on a fixed pool and on virtual threads"
    reset_topics
    # Two threads on purpose. The point is to run with fewer threads than there is work
    # to do, because that is the only condition under which the executor is the ceiling.
    npl_rate=; npl_conc=; nvi_rate=; nvi_conc=
    mpl_rate=; mpl_conc=; mpl_order=; mvi_rate=; mvi_conc=; mvi_order=
    for model in naive-pool multi-threaded; do
        for executor in platform virtual; do
            out=$(lab_run -e "CONSUMER_LAB_GROUP=$PREFIX-exec-$model-$executor" \
                -e CONSUMER_LAB_TRACK=false -e "CONSUMER_LAB_STOP_AFTER=$RECORDS" \
                -e "CONSUMER_LAB_MODEL=$model" -e "CONSUMER_LAB_EXECUTOR=$executor" \
                -e CONSUMER_LAB_THREADS=2)
            rate=$(final_field "$out" rate)
            conc=$(final_field "$out" maxPerPartition)
            disorder=$(final_field "$out" outOfOrder)
            info "$model/$executor: rate=$rate maxPerPartition=$conc outOfOrder=$disorder"
            case "$model/$executor" in
                naive-pool/platform)     npl_rate=$rate; npl_conc=$conc ;;
                naive-pool/virtual)      nvi_rate=$rate; nvi_conc=$conc ;;
                multi-threaded/platform) mpl_rate=$rate; mpl_conc=$conc; mpl_order=$disorder ;;
                multi-threaded/virtual)  mvi_rate=$rate; mvi_conc=$conc; mvi_order=$disorder ;;
            esac
        done
    done

    # naive-pool submits one task per record, so the pool size was the ceiling and
    # removing it has to show up as more records in flight inside one partition. This is
    # counted, not timed, so it does not depend on how busy the machine is.
    if [ "${nvi_conc:-0}" -gt "${npl_conc:-0}" ]; then
        pass "naive-pool went from $npl_conc to $nvi_conc records at once in one partition"
    else
        fail "virtual threads did not raise naive-pool's concurrency ($npl_conc -> $nvi_conc)"
    fi

    # The article's model keeps one task per partition and pauses that partition, so the
    # ceiling is the partition count. The executor may make it reach that ceiling sooner;
    # it must not let a second task into the same partition.
    if [ "${mvi_conc:-0}" -eq 1 ] && [ "${mvi_order:-1}" -eq 0 ]; then
        pass "multi-threaded kept one thread per partition on virtual threads too"
    else
        fail "multi-threaded broke its own rule on virtual threads: maxPerPartition=$mvi_conc outOfOrder=$mvi_order"
    fi

    # Rates are reported either way. The comparison is only asserted in the direction
    # the mechanism predicts, and only as "not slower", because wall clock on a shared
    # machine is the noisiest number here.
    if awk -v a="${nvi_rate:-0}" -v b="${npl_rate:-0}" 'BEGIN { exit !(a >= b) }'; then
        pass "naive-pool was not slower on virtual threads ($npl_rate/s -> $nvi_rate/s)"
    else
        fail "naive-pool was slower on virtual threads ($npl_rate/s -> $nvi_rate/s)"
    fi
    info "multi-threaded: $mpl_rate/s on the pool, $mvi_rate/s on virtual threads"
    info "both numbers are bounded by the partition count, not by the executor"
}

SCENARIOS="models executors poll-interval pause rebalance crash retry"

usage() {
    echo "usage: $0 [scenario ...]"
    echo
    echo "scenarios:"
    echo "  models         the three threading models on the same 300 records"
    echo "  executors      the same models on a fixed pool and on virtual threads"
    echo "  poll-interval  a batch that outlasts max.poll.interval.ms"
    echo "  pause          the article's model with and without pause()"
    echo "  rebalance      a second instance joins, with and without the listener"
    echo "  crash          SIGKILL in flight: what auto commit costs"
    echo "  retry          retry-until-success on and off the poll thread"
}

case ${1:-} in
    --list|-l) usage; exit 0 ;;
    --help|-h) usage; exit 0 ;;
esac

if [ -z "$NETWORK" ]; then
    echo "cannot find the network of container '$BROKER_CONTAINER' -- is the demo running?" >&2
    exit 1
fi
if ! docker image inspect "$LAB_IMAGE" >/dev/null 2>&1; then
    echo "image $LAB_IMAGE is missing. Build it with:" >&2
    echo "  docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-consumer.yaml build consumer-lab" >&2
    exit 1
fi

requested=${*:-$SCENARIOS}
for scenario in $requested; do
    case " $SCENARIOS " in
        *" $scenario "*) ;;
        *) echo "unknown scenario: $scenario" >&2; usage >&2; exit 2 ;;
    esac
done

for scenario in $requested; do
    "scenario_$(printf '%s' "$scenario" | tr - _)"
done

printf '\n'
if [ "$failed" -gt 0 ]; then
    printf '\033[31m%d failed\033[0m, %d passed\n' "$failed" "$passed"
    exit 1
fi
printf '\033[32mall %d checks passed\033[0m\n' "$passed"
