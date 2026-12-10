#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Runs the producer parameter experiments from src/kafka/PARAMETER-MAP.md and
# checks that each one still behaves the way the chapter says it does. Every
# scenario measures something rather than asserting it: the numbers it compares
# are printed, so a change in behaviour is visible and not just a failed test.
#
#   ./test/kafka-parameter-tests.sh                 run everything that applies
#   ./test/kafka-parameter-tests.sh --list          what the scenarios are
#   ./test/kafka-parameter-tests.sh idempotence     run one
#
# Needs a running broker (`make start`) and nothing else -- no image rebuild, and
# no Go toolchain. Everything runs through the CLI tools in the Kafka image.
#
# Scratch topics named param-test-* are created and deleted; the demo's own
# `orders` is never written to or read from. Two scenarios pause the broker for
# about half a minute, which the demo recovers from on its own; the script
# unpauses it even if interrupted.

set -eu

IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
BROKER_CONTAINER=${KAFKA_CONTAINER:-kafka}
BOOTSTRAP=${KAFKA_ADDR:-kafka:9092}
NETWORK=${KAFKA_TEST_NETWORK:-opentelemetry-demo}
LOG_DIR=${KAFKA_LOG_DIR:-/tmp/kafka-logs}
PREFIX=param-test

passed=0
failed=0

pass() { printf '  \033[32mPASS\033[0m  %s\n' "$1"; passed=$((passed + 1)); }
fail() { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; failed=$((failed + 1)); }
info() { printf '        %s\n' "$1"; }
head2() { printf '\n\033[1m%s\033[0m\n' "$1"; }

on_exit() {
    docker unpause "$BROKER_CONTAINER" >/dev/null 2>&1 || true
    for t in $(topics | grep "^$PREFIX" || true); do
        broker kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --delete --topic "$t" >/dev/null 2>&1 || true
    done
    for g in $(broker kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list 2>/dev/null \
                 | grep "^$PREFIX" || true); do
        broker kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
            --delete --group "$g" >/dev/null 2>&1 || true
    done
}
trap on_exit EXIT INT TERM

broker() {
    tool=$1
    shift
    docker exec "$BROKER_CONTAINER" "/opt/kafka/bin/$tool" "$@" 2>/dev/null
}

# A throwaway client rather than `docker exec`, so that pausing the broker does
# not also freeze the producer being measured.
client() {
    docker run --rm --network "$NETWORK" "$IMAGE" "$@" 2>&1
}

topics() { broker kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list || true; }

make_topic() {
    broker kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
        --create --topic "$1" --partitions 1 --replication-factor 1 >/dev/null 2>&1 || true
}

# The count the producer itself reports as successful, which is the number these
# experiments are about -- not how many records reached the log.
acked() { printf '%s\n' "$1" | sed -n 's/.*"acked":\([0-9]*\).*/\1/p' | tail -1; }

# Every running broker, so a log file can be looked for on the one that holds it.
broker_containers() {
    for name in "$BROKER_CONTAINER" kafka-2 kafka-3; do
        docker ps --format '{{.Names}}' | grep -qx "$name" && echo "$name"
    done
    return 0
}

# Counts the record batches a topic's log segment holds.
#
# Two things this has to get right. The topic is created with replication factor
# 1, so on a cluster its one replica lands on an arbitrary broker -- reading only
# the bootstrap broker's log directory found nothing and reported 0. And `grep -c`
# prints 0 *and* exits 1 when it matches nothing, so the old `|| echo 0` appended
# a second line: the count came back as "0\n0", and the comparison in the linger
# scenario died on "Illegal number: 0".
batches() {
    file=$LOG_DIR/$1-0/00000000000000000000.log
    for container in $(broker_containers); do
        if docker exec "$container" test -f "$file" 2>/dev/null; then
            docker exec "$container" /opt/kafka/bin/kafka-dump-log.sh --files "$file" 2>/dev/null \
                | grep -c '^baseOffset' || true
            return 0
        fi
    done
    echo 0
}

# Produces with an arbitrary producer config, written inside the client so the
# host needs no scratch files.
produce() { # topic acks count throughput extra-properties
    client sh -c "printf '%b' '${5:-}' > /tmp/p.properties
        /opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server $BOOTSTRAP \
          --topic $1 --acks $2 --max-messages $3 --throughput $4 \
          --producer.config /tmp/p.properties"
}

scenario_idempotence() {
    head2 "idempotence — the acks rule is enforced by the client, before the broker sees it"
    topic=$PREFIX-idem
    make_topic "$topic"

    out=$(produce "$topic" 1 1 -1 'enable.idempotence=true\nretries=5\n' || true)
    if printf '%s' "$out" | grep -q "Must set acks to all"; then
        pass "acks=1 with idempotence is refused at construction"
        info "$(printf '%s' "$out" | grep -o 'ConfigException.*' | head -1 | cut -c1-100)"
    else
        fail "expected a ConfigException about acks, got something else"
        info "$(printf '%s' "$out" | tail -1 | cut -c1-160)"
    fi

    out=$(produce "$topic" -1 1 -1 'enable.idempotence=true\nretries=5\n' || true)
    if [ "$(acked "$out")" = "1" ]; then
        pass "the same producer with acks=all is accepted"
    else
        fail "acks=all with idempotence did not produce"
    fi
}

scenario_acks() {
    head2 "acks — what a success report is worth when the broker cannot answer"
    topic=$PREFIX-acks

    for mode in 0 -1; do
        make_topic "$topic-$mode"
        # Eight seconds of healthy produce first: a producer that has not fetched
        # metadata yet fails at that step, where acks cannot matter.
        ( sleep 8; docker unpause "$BROKER_CONTAINER" >/dev/null 2>&1 || true
          docker pause "$BROKER_CONTAINER" >/dev/null 2>&1 || true ) &
        out=$(produce "$topic-$mode" "$mode" 60 5 '' || true)
        wait
        docker unpause "$BROKER_CONTAINER" >/dev/null 2>&1 || true
        sleep 5
        eval "acked_$(printf '%s' "$mode" | tr -d -- -)=$(acked "$out")"
    done

    zero=$acked_0
    all=$acked_1
    info "acks=0 reported $zero of 60 successful; acks=all reported $all of 60"
    if [ "${zero:-0}" -eq 60 ] && [ "${all:-60}" -lt 60 ]; then
        pass "acks=0 reports success regardless of the broker; acks=all does not"
        info "the difference, $((zero - all)) records, is what acks buys: being told"
    else
        fail "expected 60 acked at acks=0 and fewer at acks=all"
    fi
}

scenario_linger() {
    head2 "linger — latency spent to buy batching"
    a=$PREFIX-linger-0
    b=$PREFIX-linger-5s
    make_topic "$a"
    make_topic "$b"

    produce "$a" -1 50 1 'linger.ms=0\n' >/dev/null 2>&1 || true
    produce "$b" -1 50 1 'linger.ms=5000\n' >/dev/null 2>&1 || true

    n_a=$(batches "$a")
    n_b=$(batches "$b")
    info "50 records at 1/s: linger.ms=0 wrote $n_a batches, linger.ms=5000 wrote $n_b"
    if [ "$n_b" -lt "$n_a" ]; then
        pass "waiting groups records into fewer, larger requests"
        info "same data, $n_a broker round trips versus $n_b"
    else
        fail "expected fewer batches with a linger, got $n_a then $n_b"
    fi
}

scenario_max_block() {
    head2 "max.block.ms — the budget for a producer that cannot get metadata"
    topic=$PREFIX-block
    make_topic "$topic"

    docker pause "$BROKER_CONTAINER" >/dev/null 2>&1 || true
    start=$(date +%s)
    out=$(client sh -c "printf 'max.block.ms=5000\n' > /tmp/p.properties
        echo hello | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $BOOTSTRAP \
          --topic $topic --producer.config /tmp/p.properties" || true)
    elapsed=$(( $(date +%s) - start ))
    docker unpause "$BROKER_CONTAINER" >/dev/null 2>&1 || true

    if printf '%s' "$out" | grep -q "TimeoutException"; then
        pass "the send gave up after about ${elapsed}s rather than blocking forever"
        info "$(printf '%s' "$out" | grep -o 'TimeoutException.*' | head -1 | cut -c1-100)"
    else
        fail "expected a TimeoutException within the budget"
        info "$(printf '%s' "$out" | tail -1 | cut -c1-160)"
    fi
}

scenario_offset_reset() {
    head2 "auto.offset.reset — where a group with no committed offset starts"
    topic=$PREFIX-reset
    make_topic "$topic"
    seq 1 10 | docker exec -i "$BROKER_CONTAINER" /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$topic" >/dev/null 2>&1

    early=$(broker kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$topic" \
        --group "$PREFIX-early" --from-beginning --timeout-ms 8000 | grep -c . || true)
    late=$(broker kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$topic" \
        --group "$PREFIX-late" --timeout-ms 8000 | grep -c . || true)

    info "10 records already on the topic: earliest read $early, latest read $late"
    if [ "$early" -eq 10 ] && [ "$late" -eq 0 ]; then
        pass "the setting decides history versus only what arrives next"
        info "it applies only with no committed offset, which is why it looks inert later"
    else
        fail "expected 10 and 0, got $early and $late"
    fi
}

scenario_commit() {
    head2 "committed offsets — where a restarted group resumes"
    topic=$PREFIX-commit
    group=$PREFIX-resume
    make_topic "$topic"
    seq 1 20 | docker exec -i "$BROKER_CONTAINER" /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$topic" >/dev/null 2>&1

    broker kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$topic" \
        --group "$group" --from-beginning --max-messages 12 >/dev/null 2>&1 || true
    committed=$(broker kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
        --describe --group "$group" | awk -v t="$topic" '$2 == t {print $4}' | head -1)
    rest=$(broker kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$topic" \
        --group "$group" --timeout-ms 8000 | grep -c . || true)

    info "consumed 12 of 20, committed at $committed, a restart then read $rest"
    if [ "${committed:-0}" -eq 12 ] && [ "$rest" -eq 8 ]; then
        pass "the group resumed at its commit rather than replaying"
        info "the commit, not the consumer, is what remembers"
    else
        fail "expected a commit at 12 and 8 remaining, got $committed and $rest"
    fi
}

scenario_admin_timeout() {
    head2 "AdminClient timeouts — one budget nested inside another"
    docker pause "$BROKER_CONTAINER" >/dev/null 2>&1 || true
    start=$(date +%s)
    out=$(client sh -c "printf 'default.api.timeout.ms=3000\nrequest.timeout.ms=1500\n' > /tmp/a.properties
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOTSTRAP --list \
          --command-config /tmp/a.properties" || true)
    elapsed=$(( $(date +%s) - start ))
    docker unpause "$BROKER_CONTAINER" >/dev/null 2>&1 || true

    if printf '%s' "$out" | grep -q "TimeoutException"; then
        pass "the call gave up after about ${elapsed}s, at the outer budget"
        info "the inner request.timeout.ms bounds one attempt; the outer one bounds them all"
    else
        fail "expected a TimeoutException from the nested budgets"
        info "$(printf '%s' "$out" | tail -1 | cut -c1-160)"
    fi
}

scenario_min_isr_cap() {
    head2 "min.insync.replicas — where Kafka 4.x parts company with the book"
    topic=$PREFIX-isrcap
    broker kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic "$topic" \
        --partitions 1 --replication-factor 1 --config min.insync.replicas=2 >/dev/null 2>&1 || true

    out=$(produce "$topic" -1 3 -1 '' || true)
    n=$(acked "$out")
    info "RF=1 with min.insync.replicas=2, acks=all: $n of 3 acknowledged"
    if [ "${n:-0}" -eq 3 ]; then
        pass "accepted — the effective minimum is capped at the replication factor"
        info "the book's 2.x rejection needs ISR to fall below the minimum on a real cluster"
    else
        fail "expected the write to be accepted under the 4.x cap, got $n of 3"
    fi
}

scenario_offset_restore() {
    head2 "offsets — moving a group, and putting it back"
    topic=$PREFIX-restore
    group=$PREFIX-restore-group
    make_topic "$topic"
    seq 1 20 | docker exec -i "$BROKER_CONTAINER" /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$topic" >/dev/null 2>&1
    broker kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$topic" \
        --group "$group" --from-beginning --max-messages 12 >/dev/null 2>&1 || true

    at() {
        broker kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
            --describe --group "$group" | awk -v t="$topic" '$2 == t {print $4}' | head -1
    }
    saved=$(at)
    broker kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --group "$group" \
        --topic "$topic" --reset-offsets --to-earliest --execute >/dev/null 2>&1 || true
    rewound=$(at)
    broker kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --group "$group" \
        --topic "$topic" --reset-offsets --to-offset "$saved" --execute >/dev/null 2>&1 || true
    restored=$(at)

    info "committed $saved, rewound to $rewound, restored to $restored"
    if [ "${rewound:-1}" -eq 0 ] && [ "${restored:-0}" = "$saved" ]; then
        pass "a replay is reversible when the position was written down first"
        info "the group must have no live members, or they overwrite the new offsets"
    else
        fail "expected 0 then $saved, got $rewound then $restored"
    fi
}

# Scenarios below need more than the demo's single broker. They report what they
# need rather than failing, so a default run stays meaningful on one broker.
brokers_up() {
    broker kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP" \
        | grep -c "id: " || echo 1
}

scenario_isr() {
    head2 "ISR — a replica falling out, and the write that stops"
    n=$(brokers_up)
    if [ "${n:-1}" -lt 3 ]; then
        info "needs three brokers, found ${n:-1} — start with: make start-kafka-cluster"
        info "then: ./test/kafka-parameter-tests.sh isr"
        return
    fi
    topic=$PREFIX-isr
    broker kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic "$topic" \
        --partitions 1 --replication-factor 3 --config min.insync.replicas=3 >/dev/null 2>&1 || true
    victim=$(docker ps --format '{{.Names}}' | grep -E '^kafka-[23]$' | head -1)
    [ -z "$victim" ] && { info "could not find a second broker container to stop"; return; }

    docker kill "$victim" >/dev/null 2>&1 || true
    i=0
    while [ $i -lt 12 ]; do
        isr=$(broker kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic "$topic" \
            | sed -n 's/.*Isr: \([0-9,]*\).*/\1/p' | tr ',' ' ' | wc -w)
        [ "${isr:-3}" -lt 3 ] && break
        sleep 5
        i=$((i + 1))
    done
    out=$(produce "$topic" -1 3 -1 '' || true)
    docker start "$victim" >/dev/null 2>&1 || true

    info "ISR fell to ${isr:-?} of 3 with min.insync.replicas=3; acks=all acknowledged $(acked "$out") of 3"
    if printf '%s' "$out" | grep -q "NotEnoughReplicas"; then
        pass "the partition refused writes rather than accepting one it could not replicate"
    else
        fail "expected NotEnoughReplicasException once ISR fell below the minimum"
    fi
}

usage() {
    cat <<'USAGE'
usage: kafka-parameter-tests.sh [scenario ...]

chapter 3 -- the producer
  idempotence    enable.idempotence=true refuses a lowered acks, client-side
  acks           acks=0 reports success while the broker is frozen; acks=all does not
  linger         linger.ms turns the same records into fewer, larger batches
  max-block      max.block.ms bounds a send that cannot reach the broker

chapter 4 -- the consumer
  offset-reset   auto.offset.reset decides history versus only what arrives next
  commit         a restarted group resumes at its commit rather than replaying

chapter 5 -- AdminClient
  admin-timeout  request.timeout.ms bounds an attempt, default.api.timeout.ms all of them

chapter 7 -- reliability
  min-isr-cap    RF=1 with min.insync.replicas=2 is accepted in 4.x, unlike the book
  isr            ISR below the minimum stops writes -- needs three brokers

chapter 12 -- operations
  offset-restore a group can be moved and put back, if the position was saved first

With no arguments every scenario runs; those needing a cluster say so and are
skipped. acks, max-block and admin-timeout pause the broker briefly, which the
demo recovers from on its own.

Not covered here, and why: chapter 6's compaction depends on when the log
cleaner happens to run, chapter 8's transactions have no console client to drive
them, and chapters 9 to 11 need the connect, mirror or secure overlays. Those
stay manual in src/kafka/PARAMETER-MAP-TESTS.md.
USAGE
}

case "${1:-}" in
    --list|-l|--help|-h) usage; exit 0 ;;
esac

if ! docker ps --format '{{.Names}}' | grep -qx "$BROKER_CONTAINER"; then
    echo "no container named '$BROKER_CONTAINER' is running — start the demo first" >&2
    exit 1
fi

if [ $# -eq 0 ]; then
    set -- idempotence acks linger max-block offset-reset commit \
           admin-timeout min-isr-cap offset-restore isr
fi

for name in "$@"; do
    case $name in
        idempotence) scenario_idempotence ;;
        acks) scenario_acks ;;
        linger) scenario_linger ;;
        max-block) scenario_max_block ;;
        offset-reset) scenario_offset_reset ;;
        commit) scenario_commit ;;
        admin-timeout) scenario_admin_timeout ;;
        min-isr-cap) scenario_min_isr_cap ;;
        offset-restore) scenario_offset_restore ;;
        isr) scenario_isr ;;
        *) echo "unknown scenario: $name" >&2; usage; exit 2 ;;
    esac
done

printf '\n'
if [ "$failed" -gt 0 ]; then
    printf '\033[31m%d failed\033[0m, %d passed\n' "$failed" "$passed"
    exit 1
fi
printf '\033[32mall %d checks passed\033[0m\n' "$passed"
