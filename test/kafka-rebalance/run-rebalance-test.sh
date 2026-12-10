#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Chapter 4's rebalancing, as a test.
#
# The chapter's claims about rebalancing are all claims about *timing and
# membership*: a consumer that leaves politely is noticed at once, one that dies
# is noticed only when its session expires, a static member is replaced rather
# than added, and partitions are the ceiling on a group's parallelism. Each of
# those is measurable from outside the consumers, with nothing but the group
# metadata the broker already publishes.
#
#   ./test/kafka-rebalance/run-rebalance-test.sh
#   ./test/kafka-rebalance/run-rebalance-test.sh --scenario static
#   ./test/kafka-rebalance/run-rebalance-test.sh --list
#
# Scenarios:
#   graceful   SIGTERM sends LeaveGroup, so the group rebalances immediately
#   crash      SIGKILL sends nothing, so the group waits out session.timeout.ms
#   timeout    the crash delay tracks session.timeout.ms, which is the knob
#              that actually governs it
#   scale      partitions are the ceiling: a consumer past the partition count
#              joins the group and is assigned nothing
#   static     group.instance.id makes a restart replace the member instead of
#              adding one, so the group never rebalances at all
#   static-gap the other side of that bargain: a static member does not send
#              LeaveGroup even on a clean shutdown, so its partitions go
#              unconsumed until session.timeout.ms expires
#   strategy   partition.assignment.strategy reaches the group and is reported
#   all        all of the above (default)
#
# It uses its own topic and its own groups, so the demo's orders data and the
# accounting/fraud-detection groups are untouched. Consumers are plain console
# consumers from the Kafka image: no demo service, no rebuild, no feature flag.

set -eu

SCENARIO=all
TOPIC=rebalance-test
PARTITIONS=3
IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
# The broker refuses anything under group.min.session.timeout.ms, which is 6000
# by default -- measured. A short session is what keeps the crash scenarios from
# taking three quarters of a minute each.
SHORT_SESSION=${REBALANCE_TEST_SESSION_MS:-6000}
LONG_SESSION=${REBALANCE_TEST_LONG_SESSION_MS:-20000}
FAILURES=0
CONSUMERS=""

while [ $# -gt 0 ]; do
    case $1 in
        --scenario) SCENARIO=$2; shift 2 ;;
        --topic) TOPIC=$2; shift 2 ;;
        --list)
            sed -n '/^# Scenarios:/,/^#   all/p' "$0" | sed 's/^# \{0,1\}//'
            exit 0 ;;
        -h|--help)
            sed -n '6,30p' "$0" | sed 's/^# \{0,1\}//'
            exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

# Brokers are found by their compose SERVICE label, not by a name prefix: a fork
# cloned as "kafka" names its scaled replicas kafka-accounting-1 and friends, and a
# prefix match counts those as brokers. See the same note in run-reliability-test.sh.
BROKERS=$(for service in kafka kafka-2 kafka-3; do
    docker ps --filter "label=com.docker.compose.service=$service" \
        --filter "status=running" --format '{{.Names}}'
done | sort)

# A broker started outside compose carries no such label, so fall back to exact
# name matches. Anchoring both ends is what keeps this safe.
[ -n "$BROKERS" ] && [ -n "$(printf '%s' "$BROKERS" | tr -d '[:space:]')" ] || BROKERS=$(
    for name in kafka kafka-2 kafka-3; do
        docker ps --filter "name=^${name}$" --filter "status=running" --format '{{.Names}}'
    done | sort)

[ -n "$BROKERS" ] || { echo "no running kafka container found; start the demo first" >&2; exit 1; }
FIRST_BROKER=$(echo "$BROKERS" | head -1)
NETWORK=$(docker inspect "$FIRST_BROKER" \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')
BOOTSTRAP=$(echo "$BROKERS" | sed 's/$/:9092/' | paste -sd, -)
REPLICATION=$(echo "$BROKERS" | wc -l | tr -d ' ')
[ "$REPLICATION" -gt 3 ] && REPLICATION=3

# KAFKA_OPTS is cleared on purpose, and it is the difference between this
# harness measuring Kafka and measuring itself. The demo's broker image runs
# with the OpenTelemetry Java agent attached, and every CLI invocation inside
# that container pays for the agent to start: measured at 11.4s per call
# against 2.5s without it. Since the scenarios time a rebalance by polling
# group state, an 11-second probe puts a floor under every number they report
# -- the graceful scenario came back at 11.8s for a departure the broker had
# already processed in under a second.
#
# The probe is still a JVM start, so roughly 2.5s is the resolution of anything
# timed by polling here. That is why the scenarios compare timeouts seconds
# apart rather than trying to resolve tenths.
cli() {
    tool=$1
    shift
    docker exec -e KAFKA_OPTS= "$FIRST_BROKER" "/opt/kafka/bin/$tool" \
        --bootstrap-server "$BOOTSTRAP" "$@" 2>/dev/null
}

pass() { printf '  PASS  %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; FAILURES=$((FAILURES + 1)); }
note() { printf '  note  %s\n' "$1"; }

# "<STATE> <#MEMBERS>" for a group, or empty when the group does not exist yet.
group_state() {
    cli kafka-consumer-groups.sh --describe --group "$1" --state \
        | awk 'NR>2 && NF {print $(NF-1), $NF}'
}

# Partitions held by each member, biggest first, joined by "/" -- e.g. 2/1, or
# 1/1/1/0 when a consumer joined past the partition count.
member_partitions() {
    cli kafka-consumer-groups.sh --describe --group "$1" --members \
        | awk 'NR>2 && NF {print $NF}' | sort -rn | paste -sd/ -
}

# Total lag across the group's partitions. The LAG column is the sixth; rows
# without a number in it are headers or partitions with no committed offset yet.
group_lag() {
    cli kafka-consumer-groups.sh --describe --group "$1" \
        | awk 'NR>2 && NF>=6 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'
}

# Milliseconds until the group's lag reaches zero, or TIMEOUT. This is the
# processing gap as an application would feel it: not "when was the partition
# reassigned" but "when was the backlog on it actually consumed".
wait_caught_up() {
    group=$1
    limit=${2:-60}
    started=$(date +%s%N)
    i=0
    while [ "$i" -lt $((limit * 4)) ]; do
        if [ "$(group_lag "$group")" = "0" ]; then
            echo $(( ($(date +%s%N) - started) / 1000000 ))
            return 0
        fi
        i=$((i + 1))
        sleep 0.25
    done
    echo TIMEOUT
}

# Starts a console consumer as a detached container. Extra --consumer-property
# arguments are passed through, which is how each scenario sets its knob.
start_consumer() {
    name=$1
    group=$2
    shift 2
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker run -d --name "$name" --network "$NETWORK" "$IMAGE" \
        /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" \
        --topic "$TOPIC" --group "$group" --from-beginning "$@" >/dev/null
    CONSUMERS="$CONSUMERS $name"
}

# Milliseconds until the group is Stable with the wanted member count, or TIMEOUT.
wait_stable() {
    group=$1
    want=$2
    limit=${3:-60}
    started=$(date +%s%N)
    i=0
    while [ "$i" -lt $((limit * 4)) ]; do
        state=$(group_state "$group")
        if [ "$state" = "Stable $want" ]; then
            echo $(( ($(date +%s%N) - started) / 1000000 ))
            return 0
        fi
        i=$((i + 1))
        sleep 0.25
    done
    echo TIMEOUT
}

cleanup() {
    for c in $CONSUMERS; do docker rm -f "$c" >/dev/null 2>&1 || true; done
    for g in $(cli kafka-consumer-groups.sh --list 2>/dev/null | grep '^rebalance-test-' || true); do
        cli kafka-consumer-groups.sh --delete --group "$g" >/dev/null 2>&1 || true
    done
    cli kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "brokers:      $(echo "$BROKERS" | paste -sd, -)"
echo "scenario:     $SCENARIO"
echo "topic:        $TOPIC ($PARTITIONS partitions)"
echo "session:      short=${SHORT_SESSION}ms long=${LONG_SESSION}ms"
echo

cli kafka-topics.sh --create --if-not-exists --topic "$TOPIC" \
    --partitions "$PARTITIONS" --replication-factor "$REPLICATION" >/dev/null 2>&1 || true
seq 1 60 | docker exec -i "$FIRST_BROKER" /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" >/dev/null 2>&1 || true

# Two consumers on a short session, used by both the graceful and crash halves.
# Returns once the group is Stable with two members.
start_pair() {
    group=$1
    session=$2
    start_consumer rb-a "$group" \
        --consumer-property "session.timeout.ms=$session" \
        --consumer-property "heartbeat.interval.ms=$((session / 3))"
    start_consumer rb-b "$group" \
        --consumer-property "session.timeout.ms=$session" \
        --consumer-property "heartbeat.interval.ms=$((session / 3))"
    wait_stable "$group" 2 60 >/dev/null
}

GRACEFUL_MS=""
CRASH_MS=""

# ---------------------------------------------------------------- graceful

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "graceful" ]; then
    echo "== a consumer that leaves politely =="
    g=rebalance-test-graceful
    start_pair "$g" "$SHORT_SESSION"
    echo "  two consumers, partitions split $(member_partitions "$g")"
    # docker stop sends SIGTERM, which the consumer handles by sending LeaveGroup
    # before exiting. The coordinator therefore knows immediately and does not
    # wait for the session to expire.
    ( docker stop -t 15 rb-b >/dev/null 2>&1 || true ) &
    GRACEFUL_MS=$(wait_stable "$g" 1 60)
    wait 2>/dev/null || true
    echo "  after SIGTERM, Stable with 1 member in ${GRACEFUL_MS} ms"
    if [ "$GRACEFUL_MS" != "TIMEOUT" ] && [ "$GRACEFUL_MS" -lt "$SHORT_SESSION" ]; then
        pass "the rebalance beat the session timeout, so it was LeaveGroup not expiry"
    else
        fail "expected a rebalance faster than ${SHORT_SESSION}ms, got ${GRACEFUL_MS}"
    fi
    [ "$(member_partitions "$g")" = "3" ] && pass "the survivor took all $PARTITIONS partitions" \
        || fail "survivor holds $(member_partitions "$g"), expected all $PARTITIONS"
    docker rm -f rb-a rb-b >/dev/null 2>&1 || true
    echo
fi

# ---------------------------------------------------------------- crash

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "crash" ]; then
    echo "== a consumer that dies without saying so =="
    g=rebalance-test-crash
    start_pair "$g" "$SHORT_SESSION"
    echo "  two consumers, partitions split $(member_partitions "$g")"
    # SIGKILL leaves no chance to send LeaveGroup, so the coordinator only finds
    # out when heartbeats stop arriving for session.timeout.ms.
    docker kill rb-b >/dev/null
    CRASH_MS=$(wait_stable "$g" 1 90)
    echo "  after SIGKILL, Stable with 1 member in ${CRASH_MS} ms"
    if [ "$CRASH_MS" = "TIMEOUT" ]; then
        fail "the group never returned to Stable with one member"
    else
        # Detection starts from the last heartbeat, not from the kill, so the
        # delay lands within about one heartbeat interval below the session
        # timeout rather than exactly on it.
        floor=$((SHORT_SESSION - SHORT_SESSION / 3 - 1000))
        [ "$CRASH_MS" -ge "$floor" ] \
            && pass "the group waited for the session to expire (>= ${floor}ms)" \
            || fail "rebalanced in ${CRASH_MS}ms, too fast to be session expiry"
    fi
    docker rm -f rb-a rb-b >/dev/null 2>&1 || true
    if [ -n "$GRACEFUL_MS" ] && [ "$GRACEFUL_MS" != "TIMEOUT" ] && [ "$CRASH_MS" != "TIMEOUT" ]; then
        [ "$GRACEFUL_MS" -lt "$CRASH_MS" ] \
            && pass "leaving (${GRACEFUL_MS}ms) is noticed sooner than dying (${CRASH_MS}ms)" \
            || fail "graceful ${GRACEFUL_MS}ms was not faster than crash ${CRASH_MS}ms"
    fi
    echo
fi

# ---------------------------------------------------------------- timeout

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "timeout" ]; then
    echo "== which knob governs the crash delay =="
    short_ms=""
    long_ms=""
    for session in "$SHORT_SESSION" "$LONG_SESSION"; do
        g="rebalance-test-timeout-$session"
        start_pair "$g" "$session"
        docker kill rb-b >/dev/null
        ms=$(wait_stable "$g" 1 120)
        echo "  session.timeout.ms=${session} -> rebalanced in ${ms} ms"
        [ "$session" = "$SHORT_SESSION" ] && short_ms=$ms || long_ms=$ms
        docker rm -f rb-a rb-b >/dev/null 2>&1 || true
    done
    if [ "$short_ms" = "TIMEOUT" ] || [ "$long_ms" = "TIMEOUT" ]; then
        fail "one of the two runs never stabilised"
    elif [ "$long_ms" -gt "$short_ms" ]; then
        pass "the delay follows session.timeout.ms, not a fixed constant"
    else
        fail "raising session.timeout.ms did not lengthen the delay"
    fi
    echo
fi

# ---------------------------------------------------------------- scale

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "scale" ]; then
    echo "== partitions are the ceiling on a group =="
    g=rebalance-test-scale
    n=0
    last=""
    while [ "$n" -lt $((PARTITIONS + 1)) ]; do
        n=$((n + 1))
        start_consumer "rb-s$n" "$g" \
            --consumer-property "session.timeout.ms=$SHORT_SESSION" \
            --consumer-property "heartbeat.interval.ms=$((SHORT_SESSION / 3))"
        wait_stable "$g" "$n" 60 >/dev/null
        last=$(member_partitions "$g")
        echo "  consumers=$n  partitions per member: $last"
    done
    # One consumer more than there are partitions: it is a full member of the
    # group and owns nothing. Adding it did not add throughput.
    case "$last" in
        *"/0") pass "the consumer past the partition count was assigned nothing" ;;
        *) fail "expected the last member to hold 0 partitions, got $last" ;;
    esac
    i=0
    while [ "$i" -lt "$n" ]; do i=$((i + 1)); docker rm -f "rb-s$i" >/dev/null 2>&1 || true; done
    echo
fi

# ---------------------------------------------------------------- static

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "static" ]; then
    echo "== static membership: replaced, not added =="
    # Both halves kill a consumer and restart it at once, well inside the session
    # timeout. The question is whether the returning consumer is understood to be
    # the same member as before.
    for mode in dynamic static; do
        g="rebalance-test-$mode"
        inst=""
        [ "$mode" = "static" ] && inst=yes
        for n in a b; do
            if [ -n "$inst" ]; then
                start_consumer "rb-$n" "$g" \
                    --consumer-property "session.timeout.ms=$LONG_SESSION" \
                    --consumer-property "heartbeat.interval.ms=$((LONG_SESSION / 3))" \
                    --consumer-property "group.instance.id=rb-$n"
            else
                start_consumer "rb-$n" "$g" \
                    --consumer-property "session.timeout.ms=$LONG_SESSION" \
                    --consumer-property "heartbeat.interval.ms=$((LONG_SESSION / 3))"
            fi
        done
        wait_stable "$g" 2 60 >/dev/null

        docker kill rb-b >/dev/null
        if [ -n "$inst" ]; then
            start_consumer rb-b "$g" \
                --consumer-property "session.timeout.ms=$LONG_SESSION" \
                --consumer-property "heartbeat.interval.ms=$((LONG_SESSION / 3))" \
                --consumer-property "group.instance.id=rb-b"
        else
            start_consumer rb-b "$g" \
                --consumer-property "session.timeout.ms=$LONG_SESSION" \
                --consumer-property "heartbeat.interval.ms=$((LONG_SESSION / 3))"
        fi

        # Sample the group while the restarted consumer rejoins. A dynamic member
        # comes back as a stranger, so the dead one is still counted and the group
        # briefly holds three; a static one takes its own place and the group never
        # leaves Stable.
        max=0
        states=""
        i=0
        while [ "$i" -lt 55 ]; do
            s=$(group_state "$g")
            m=$(echo "$s" | awk '{print $2}')
            case "$m" in ''|*[!0-9]*) ;; *) [ "$m" -gt "$max" ] && max=$m ;; esac
            case "$states" in *"${s};"*) ;; *) states="$states ${s};" ;; esac
            i=$((i + 1))
            sleep 0.4
        done
        echo "  $mode: peak members $max, states seen:$states"
        if [ "$mode" = "dynamic" ]; then
            [ "$max" -gt 2 ] \
                && pass "the restarted consumer joined as a new member ($max at once)" \
                || note "no third member observed; sampling may have missed the window"
        else
            [ "$max" -le 2 ] \
                && pass "the restarted consumer replaced its old identity, no rebalance" \
                || fail "static membership still produced $max members"
        fi
        docker rm -f rb-a rb-b >/dev/null 2>&1 || true
    done
    echo
fi

# ---------------------------------------------------------------- static-gap

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "static-gap" ]; then
    echo "== static membership: what the restart safety costs =="
    # The `static` scenario above measures what group.instance.id buys: a restart
    # replaces the member and the group never rebalances. This measures the price
    # of the same property. A static member is *defined* as one the coordinator
    # keeps waiting for, so it does not send LeaveGroup even when it is shut down
    # politely -- and its partitions stay unowned until the session expires.
    #
    # Each row stops a consumer with SIGTERM, which is as clean an exit as there
    # is, and then times two things: when the survivor is given the orphaned
    # partitions, and when the backlog that piled up on them is actually consumed.
    printf '  %-34s %12s %12s\n' "" "reassigned" "caught up"

    STATIC_SHORT_MS=""
    STATIC_LONG_MS=""
    DYNAMIC_MS=""

    for row in "dynamic $SHORT_SESSION" "static $SHORT_SESSION" "static $LONG_SESSION"; do
        mode=$(echo "$row" | awk '{print $1}')
        session=$(echo "$row" | awk '{print $2}')
        g="rebalance-test-gap-$mode-$session"

        for n in a b; do
            if [ "$mode" = "static" ]; then
                start_consumer "rb-$n" "$g" \
                    --consumer-property "session.timeout.ms=$session" \
                    --consumer-property "heartbeat.interval.ms=$((session / 3))" \
                    --consumer-property "auto.commit.interval.ms=500" \
                    --consumer-property "group.instance.id=rb-$n"
            else
                start_consumer "rb-$n" "$g" \
                    --consumer-property "session.timeout.ms=$session" \
                    --consumer-property "heartbeat.interval.ms=$((session / 3))" \
                    --consumer-property "auto.commit.interval.ms=500"
            fi
        done
        wait_stable "$g" 2 60 >/dev/null
        wait_caught_up "$g" 30 >/dev/null

        # SIGTERM, not SIGKILL: the point is that even a polite exit costs this.
        stop_started=$(date +%s%N)
        ( docker stop -t 15 rb-b >/dev/null 2>&1 || true ) &
        # Records arriving right after the shutdown, which is what a live topic
        # does. Whatever lands on the orphaned partitions has nobody to read it.
        # Backgrounded so that starting a producer container does not count
        # against the reassignment being timed.
        ( seq 1 60 | docker exec -i "$FIRST_BROKER" /opt/kafka/bin/kafka-console-producer.sh \
            --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" >/dev/null 2>&1 || true ) &

        # Both figures are measured from the shutdown rather than from the call,
        # so they are comparable with each other and across rows.
        state=$(wait_stable "$g" 1 60)
        reassigned=$(( ($(date +%s%N) - stop_started) / 1000000 ))
        [ "$state" = "TIMEOUT" ] && reassigned=TIMEOUT
        lag=$(wait_caught_up "$g" 60)
        caught=$(( ($(date +%s%N) - stop_started) / 1000000 ))
        [ "$lag" = "TIMEOUT" ] && caught=TIMEOUT
        wait 2>/dev/null || true

        printf '  %-34s %10s ms %10s ms\n' "$mode, session ${session}ms" "$reassigned" "$caught"
        case "$mode $session" in
            "dynamic $SHORT_SESSION") DYNAMIC_MS=$reassigned ;;
            "static $SHORT_SESSION") STATIC_SHORT_MS=$reassigned ;;
            "static $LONG_SESSION") STATIC_LONG_MS=$reassigned ;;
        esac
        docker rm -f rb-a rb-b >/dev/null 2>&1 || true
    done
    echo

    if [ "$DYNAMIC_MS" != "TIMEOUT" ] && [ "$STATIC_SHORT_MS" != "TIMEOUT" ]; then
        if [ "$DYNAMIC_MS" -lt "$SHORT_SESSION" ] && [ "$STATIC_SHORT_MS" -ge $((SHORT_SESSION / 2)) ]; then
            pass "the dynamic member's LeaveGroup was acted on at once; the static member's clean stop was not"
        else
            fail "expected dynamic under ${SHORT_SESSION}ms and static near it, got ${DYNAMIC_MS} and ${STATIC_SHORT_MS}"
        fi
    else
        fail "a measurement timed out: dynamic=$DYNAMIC_MS static=$STATIC_SHORT_MS"
    fi

    if [ "$STATIC_LONG_MS" != "TIMEOUT" ] && [ "$STATIC_SHORT_MS" != "TIMEOUT" ]; then
        if [ "$STATIC_LONG_MS" -gt "$STATIC_SHORT_MS" ]; then
            pass "the gap tracks session.timeout.ms: ${SHORT_SESSION}ms -> ${STATIC_SHORT_MS}ms, ${LONG_SESSION}ms -> ${STATIC_LONG_MS}ms"
        else
            fail "raising session.timeout.ms did not lengthen the gap: ${STATIC_SHORT_MS} then ${STATIC_LONG_MS}"
        fi
    fi

    note "that is the trade: session.timeout.ms high enough that a restart does not"
    note "rebalance, low enough that a machine that is really gone is noticed before"
    note "its partitions have built a backlog worth caring about"
    echo
fi

# ---------------------------------------------------------------- strategy

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "strategy" ]; then
    echo "== the assignment strategy the group actually agreed on =="
    for class in CooperativeStickyAssignor RoundRobinAssignor; do
        short=$(echo "$class" | sed 's/Assignor$//')
        g="rebalance-test-strategy-$short"
        for n in a b; do
            start_consumer "rb-$n" "$g" \
                --consumer-property "session.timeout.ms=$SHORT_SESSION" \
                --consumer-property "heartbeat.interval.ms=$((SHORT_SESSION / 3))" \
                --consumer-property "partition.assignment.strategy=org.apache.kafka.clients.consumer.$class"
        done
        wait_stable "$g" 2 60 >/dev/null
        reported=$(cli kafka-consumer-groups.sh --describe --group "$g" --state \
            | awk 'NR>2 && NF {print $(NF-2)}')
        echo "  $class -> group reports '$reported', partitions $(member_partitions "$g")"
        [ -n "$reported" ] && [ "$reported" != "range" ] \
            && pass "the configured strategy reached the group" \
            || fail "group reports '$reported'; the property did not take effect"
        docker rm -f rb-a rb-b >/dev/null 2>&1 || true
    done
    # The eager/cooperative difference is in what is revoked *during* a rebalance,
    # which the group metadata never shows -- only the client logs do. Chapter 4 of
    # PARAMETER-MAP-TESTS covers that half against the demo's own consumers.
    note "revocation behaviour (eager vs cooperative) needs client logs, not group metadata"
    echo
fi

echo "------------------------------------------------------------"
if [ "$FAILURES" -eq 0 ]; then
    echo "RESULT: all checks passed."
    echo
    echo "Rebalancing is not one event with one cost. Leaving is cheap, dying costs"
    echo "a session timeout, a restart costs nothing at all when the member has an"
    echo "identity to come back to, and a consumer past the partition count costs a"
    echo "rebalance to gain nothing."
else
    echo "RESULT: $FAILURES check(s) failed."
    exit 1
fi
