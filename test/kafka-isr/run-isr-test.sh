#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# The in-sync replica set, as a test.
#
# The parameter harness already checks the one consequence of ISR loss that stops
# a producer -- NotEnoughReplicasException. What it does not check is the state
# itself: when the set shrinks, how long that takes, which of the broker's three
# diagnostic flags it lights up, whether the partition is still writable, where
# leadership went, and what lands in Elr. Those are the claims chapters 6 and 7
# make, and they are the ones that quietly rot.
#
#   ./test/kafka-isr/run-isr-test.sh
#   ./test/kafka-isr/run-isr-test.sh --scenario elr
#   ./test/kafka-isr/run-isr-test.sh --list
#
# Scenarios:
#   shrink   a dead replica leaves the ISR, and it is the broker session that
#            decides when -- not replica.lag.time.max.ms, which is three times
#            longer and governs a follower that is alive but behind
#   expand   the replica returns and the ISR grows back on its own
#   states   under-replicated, at-min-ISR and under-min-ISR are three different
#            things, and only the last one stops writes
#   leader   leadership leaves a dead broker for a surviving in-sync replica,
#            and does not come back by itself
#   elr      a replica leaving the ISR does not simply "move to Elr"; Elr stays
#            empty while the minimum is still met (the window below it is timing
#            dependent -- the scenario reports it rather than asserting it)
#   all      all of the above (default)
#
# Needs the three brokers of compose.kafka-cluster.yaml; it skips rather than
# fails on a single broker. It uses its own topics and restores the broker it
# stopped even when interrupted.

set -eu

SCENARIO=all
PREFIX=isr-test
IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
FAILURES=0
VICTIM=""

while [ $# -gt 0 ]; do
    case $1 in
        --scenario) SCENARIO=$2; shift 2 ;;
        --list)
            sed -n '/^# Scenarios:/,/^#   all/p' "$0" | sed 's/^# \{0,1\}//'
            exit 0 ;;
        -h|--help)
            sed -n '6,32p' "$0" | sed 's/^# \{0,1\}//'
            exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

# Brokers by compose SERVICE label, with exact-name fallback for brokers started
# outside compose. See the same note in run-reliability-test.sh.
BROKERS=$(for service in kafka kafka-2 kafka-3; do
    docker ps --filter "label=com.docker.compose.service=$service" \
        --filter "status=running" --format '{{.Names}}'
done | sort)
[ -n "$BROKERS" ] && [ -n "$(printf '%s' "$BROKERS" | tr -d '[:space:]')" ] || BROKERS=$(
    for name in kafka kafka-2 kafka-3; do
        docker ps --filter "name=^${name}$" --filter "status=running" --format '{{.Names}}'
    done | sort)

[ -n "$BROKERS" ] || { echo "no running kafka container found; start the demo first" >&2; exit 1; }
BROKER_COUNT=$(echo "$BROKERS" | wc -l | tr -d ' ')
FIRST_BROKER=$(echo "$BROKERS" | head -1)
NETWORK=$(docker inspect "$FIRST_BROKER" \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')
BOOTSTRAP=$(echo "$BROKERS" | sed 's/$/:9092/' | paste -sd, -)

cli() {
    tool=$1
    shift
    docker exec "$FIRST_BROKER" "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@" 2>/dev/null
}

pass() { printf '  PASS  %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; FAILURES=$((FAILURES + 1)); }
note() { printf '  note  %s\n' "$1"; }

describe() { cli kafka-topics.sh --describe --topic "$1" | grep 'Partition:'; }
isr_list()  { describe "$1" | sed -n 's/.*Isr: \([0-9,]*\).*/\1/p'; }
isr_count() { isr_list "$1" | tr ',' ' ' | wc -w | tr -d ' '; }
leader_of() { describe "$1" | sed -n 's/.*Leader: \([0-9]*\).*/\1/p'; }
# Elr is printed as an empty field when nothing is eligible, so the awk has to
# read the column rather than the presence of the word.
elr_of()    { describe "$1" | sed -n 's/.*Elr: *\([0-9,]*\).*/\1/p'; }

# Does the topic appear under one of the broker's diagnostic filters?
flagged() { n=$(cli kafka-topics.sh --describe --"$2" | grep -c "Topic: $1" || true); [ "$n" -gt 0 ]; }

# Acknowledged records from a short acks=all produce; 0 when the partition
# refused the write.
acked() {
    docker run --rm --network "$NETWORK" "$IMAGE" \
        /opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server "$BOOTSTRAP" \
        --topic "$1" --max-messages 2 --acks -1 2>&1 \
        | sed -n 's/.*"acked":\([0-9]*\).*/\1/p' | tail -1
}

make_topic() {
    cli kafka-topics.sh --create --if-not-exists --topic "$1" --partitions 1 \
        --replication-factor 3 --config "min.insync.replicas=$2" >/dev/null 2>&1 || true
}

# Milliseconds until the ISR of a topic reaches the wanted size.
wait_isr() {
    topic=$1
    want=$2
    op=$3
    limit=${4:-60}
    started=$(date +%s%N)
    i=0
    while [ "$i" -lt $((limit * 4)) ]; do
        n=$(isr_count "$topic")
        if [ "$op" = "lt" ] && [ "${n:-9}" -lt "$want" ]; then
            echo $(( ($(date +%s%N) - started) / 1000000 )); return 0
        fi
        if [ "$op" = "ge" ] && [ "${n:-0}" -ge "$want" ]; then
            echo $(( ($(date +%s%N) - started) / 1000000 )); return 0
        fi
        i=$((i + 1)); sleep 0.25
    done
    echo TIMEOUT
}

kill_follower() {
    # Never stop the broker the tooling talks through, and prefer one that is not
    # the partition leader so the scenario is about the ISR rather than election.
    for b in $BROKERS; do
        [ "$b" = "$FIRST_BROKER" ] && continue
        VICTIM=$b
        docker kill "$b" >/dev/null 2>&1 || true
        return 0
    done
    return 1
}

restore_victim() {
    [ -n "$VICTIM" ] || return 0
    docker start "$VICTIM" >/dev/null 2>&1 || true
    VICTIM=""
    # Give the returning broker time to rejoin before the next scenario measures.
    i=0
    while [ "$i" -lt 120 ]; do
        [ "$(isr_count "$PREFIX-min2")" -ge 3 ] 2>/dev/null && break
        i=$((i + 1)); sleep 0.5
    done
}

cleanup() {
    [ -n "$VICTIM" ] && docker start "$VICTIM" >/dev/null 2>&1 || true
    VICTIM=""
    for t in "$PREFIX-min2" "$PREFIX-min3"; do
        cli kafka-topics.sh --delete --topic "$t" >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "brokers:      $BROKER_COUNT ($(echo "$BROKERS" | paste -sd, -))"
echo "scenario:     $SCENARIO"
echo

if [ "$BROKER_COUNT" -lt 3 ]; then
    echo "SKIP: the ISR only has somewhere to shrink to on a replicated cluster."
    echo "      Start three brokers with: make start-kafka-cluster"
    exit 0
fi

# The two topics differ in one setting, which is the whole point: same replication
# factor, same failure, different verdict on whether writes may continue.
make_topic "$PREFIX-min2" 2
make_topic "$PREFIX-min3" 3
sleep 3

LAG_MAX=$(cli kafka-configs.sh --describe --entity-type brokers --entity-name 1 --all \
    | sed -n 's/.*replica.lag.time.max.ms=\([0-9]*\).*/\1/p' | head -1)
SESSION=$(cli kafka-configs.sh --describe --entity-type brokers --entity-name 1 --all \
    | sed -n 's/.*broker.session.timeout.ms=\([0-9]*\).*/\1/p' | head -1)
LAG_MAX=${LAG_MAX:-30000}
SESSION=${SESSION:-9000}
echo "broker.session.timeout.ms=$SESSION   replica.lag.time.max.ms=$LAG_MAX"
echo

SHRINK_MS=""

# ---------------------------------------------------------------- shrink

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "shrink" ]; then
    echo "== a replica leaves the ISR, and what decides when =="
    echo "  before: Isr $(isr_list "$PREFIX-min2") (3 replicas)"
    kill_follower
    echo "  killed $VICTIM"
    SHRINK_MS=$(wait_isr "$PREFIX-min2" 3 lt 60)
    echo "  ISR shrank in ${SHRINK_MS} ms -> Isr $(isr_list "$PREFIX-min2")"
    if [ "$SHRINK_MS" = "TIMEOUT" ]; then
        fail "the ISR never shrank"
    else
        # The distinction this scenario exists for. A dead broker stops sending
        # heartbeats, so the controller fences it after broker.session.timeout.ms
        # and does not wait out replica.lag.time.max.ms, which is for a follower
        # that is alive and merely behind.
        [ "$SHRINK_MS" -lt "$LAG_MAX" ] \
            && pass "faster than replica.lag.time.max.ms (${LAG_MAX}ms), so that is not the knob" \
            || fail "took ${SHRINK_MS}ms, at or past replica.lag.time.max.ms"
        floor=$((SESSION - SESSION / 3))
        [ "$SHRINK_MS" -ge "$floor" ] \
            && pass "at least the broker session (>= ${floor}ms), which is the knob" \
            || fail "took ${SHRINK_MS}ms, too fast to be the broker session expiring"
    fi
    echo
fi

# ---------------------------------------------------------------- states

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "states" ]; then
    echo "== three states, one failure =="
    [ -n "$VICTIM" ] || { kill_follower; wait_isr "$PREFIX-min2" 3 lt 60 >/dev/null; }
    for t in "$PREFIX-min2" "$PREFIX-min3"; do
        min=$(echo "$t" | sed 's/.*min//')
        u=no; a=no; b=no
        flagged "$t" under-replicated-partitions && u=yes
        flagged "$t" at-min-isr-partitions && a=yes
        flagged "$t" under-min-isr-partitions && b=yes
        n=$(acked "$t")
        echo "  min.insync.replicas=$min  Isr $(isr_list "$t")  under-replicated=$u at-min-isr=$a under-min-isr=$b  acked=${n:-0}"
        if [ "$min" = "2" ]; then
            { [ "$u" = yes ] && [ "$a" = yes ] && [ "$b" = no ]; } \
                && pass "ISR equal to the minimum is at-min-ISR, not under it" \
                || fail "expected under-replicated+at-min-ISR only, got u=$u a=$a b=$b"
            [ "${n:-0}" = "2" ] && pass "and the partition still takes acks=all writes" \
                || fail "expected the write to succeed at the minimum, acked ${n:-0}"
        else
            { [ "$u" = yes ] && [ "$b" = yes ]; } \
                && pass "ISR below the minimum is under-min-ISR" \
                || fail "expected under-replicated+under-min-ISR, got u=$u a=$a b=$b"
            [ "${n:-0}" = "0" ] && pass "and the partition refuses acks=all writes" \
                || fail "expected the write to be refused below the minimum, acked ${n:-0}"
        fi
    done
    note "same replication factor, same dead broker: only min.insync.replicas differs"
    echo
fi

# ---------------------------------------------------------------- leader

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "leader" ]; then
    echo "== leadership leaves a broker that is gone =="
    [ -n "$VICTIM" ] || { kill_follower; wait_isr "$PREFIX-min2" 3 lt 60 >/dev/null; }
    dead_id=$(echo "$VICTIM" | sed 's/[^0-9]//g'); dead_id=${dead_id:-1}
    [ "$VICTIM" = "kafka" ] && dead_id=1
    moved=0
    for t in "$PREFIX-min2" "$PREFIX-min3"; do
        l=$(leader_of "$t")
        echo "  $t leader=$l, dead broker=$dead_id, Isr $(isr_list "$t")"
        [ "$l" = "$dead_id" ] && moved=1
    done
    [ "$moved" -eq 0 ] \
        && pass "no partition is led by the broker that is down" \
        || fail "a partition still names the dead broker as leader"
    # Leadership does not drift back on its own; that is what the preferred
    # election in kafka-admin.sh is for, and why chapter 13 says to run it before
    # diagnosing an imbalance.
    note "it does not return on restart either -- preferred election is a deliberate act"
    echo
fi

# ---------------------------------------------------------------- elr

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "elr" ]; then
    echo "== Elr fills only below the minimum =="
    [ -n "$VICTIM" ] || { kill_follower; wait_isr "$PREFIX-min2" 3 lt 60 >/dev/null; }
    e2=$(elr_of "$PREFIX-min2")
    e3=$(elr_of "$PREFIX-min3")
    echo "  min.insync.replicas=2 (Isr $(isr_list "$PREFIX-min2")) -> Elr '${e2}'"
    echo "  min.insync.replicas=3 (Isr $(isr_list "$PREFIX-min3")) -> Elr '${e3}'"
    # The only half of this that is safe to assert. Every run agrees that a
    # partition still meeting its minimum has nothing eligible pending, which is
    # the point the chapter 6 note exists to make: a replica dropping out of the
    # ISR does not simply "move to Elr".
    [ -z "$e2" ] && pass "empty while the ISR still meets the minimum" \
        || fail "Elr held '$e2' although the ISR met the minimum"
    # The other half is deliberately not an assertion. Measured across five runs
    # on this cluster, Elr was populated twice and empty three times for the same
    # topic and the same kill: the replica only lands there if the ISR shrinks
    # while it is still unfenced, and it is dropped again once the controller
    # fences the broker -- which happens seconds later, without waiting for the
    # broker to come back. Asserting it would fail for reasons that are not bugs.
    if [ -n "$e3" ]; then
        note "Elr held '$e3' below the minimum -- caught the window this run"
    else
        note "Elr empty below the minimum; the window had already closed (timing dependent)"
    fi
    echo
fi

# ---------------------------------------------------------------- expand

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "expand" ]; then
    echo "== the replica comes back =="
    [ -n "$VICTIM" ] || { kill_follower; wait_isr "$PREFIX-min2" 3 lt 60 >/dev/null; }
    back=$VICTIM
    started=$(date +%s%N)
    docker start "$VICTIM" >/dev/null 2>&1 || true
    VICTIM=""
    ms=$(wait_isr "$PREFIX-min2" 3 ge 120)
    echo "  restarted $back, ISR back to $(isr_count "$PREFIX-min2") in ${ms} ms"
    [ "$ms" != "TIMEOUT" ] && pass "the ISR grew back with no operator action" \
        || fail "the ISR never returned to three replicas"
    e3=$(elr_of "$PREFIX-min3")
    [ -z "$e3" ] && pass "and Elr emptied again" || fail "Elr still holds '$e3' after recovery"
    n=$(acked "$PREFIX-min3")
    [ "${n:-0}" = "2" ] && pass "the min.insync.replicas=3 topic accepts writes again" \
        || fail "expected writes to resume, acked ${n:-0}"
    echo
fi

restore_victim

echo "------------------------------------------------------------"
if [ "$FAILURES" -eq 0 ]; then
    echo "RESULT: all checks passed."
    echo
    echo "One dead broker produces three different situations depending on"
    echo "min.insync.replicas alone: short of the target, exactly at the minimum"
    echo "and still writable, or below it and read-only. The ISR is the state that"
    echo "tells them apart, and it repairs itself when the replica returns."
else
    echo "RESULT: $FAILURES check(s) failed."
    exit 1
fi
