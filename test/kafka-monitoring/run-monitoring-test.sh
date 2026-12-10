#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Chapter 13 of Kafka: The Definitive Guide, as a test.
#
# The chapter is about knowing a broker is in trouble. That is only checkable by
# putting one in trouble and reading both places the demo reports it: the CLI
# diagnostics, and the metrics that reach Prometheus through the kafkametrics
# receiver. This harness injects the failure and asserts both agree.
#
#   ./test/kafka-monitoring/run-monitoring-test.sh
#   ./test/kafka-monitoring/run-monitoring-test.sh --scenario names
#   ./test/kafka-monitoring/run-monitoring-test.sh --list
#
# Scenarios:
#   names      every metric the manual documents is present, and the _ratio trap
#              (querying kafka_consumer_group_lag returns nothing) still holds
#   urp        kill a broker: under-replicated and at-min-ISR fill in the CLI,
#              kafka_brokers drops and the under-replicated count rises in
#              Prometheus, and both go back after the broker returns
#   lag        a group left behind reports the same lag to the CLI and Prometheus
#   all        all of the above (default)
#
# It writes to its own topic and never touches the demo's orders data. The urp
# scenario needs the three brokers of compose.kafka-cluster.yaml; the metric half
# of every scenario needs prometheus, so run the observability profile too.

set -eu

SCENARIO=all
TOPIC=monitoring-test
PARTITIONS=3
IMAGE=${KAFKA_TEST_IMAGE:-apache/kafka:4.3.1}
# The receiver's collection_interval is 10s, so a value read sooner than that after
# a change is the previous scrape. Two intervals plus slack is the shortest wait
# that is not a race.
SETTLE=${MONITORING_TEST_SETTLE:-25}
FAILURES=0

while [ $# -gt 0 ]; do
    case $1 in
        --scenario) SCENARIO=$2; shift 2 ;;
        --topic) TOPIC=$2; shift 2 ;;
        --settle) SETTLE=$2; shift 2 ;;
        --list)
            sed -n '/^# Scenarios:/,/^#   all/p' "$0" | sed 's/^# \{0,1\}//'
            exit 0 ;;
        -h|--help)
            sed -n '6,27p' "$0" | sed 's/^# \{0,1\}//'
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

# A broker started outside compose carries no such label, so fall back to exact name
# matches -- one per broker service. Anchoring both ends is what keeps this safe:
# ^kafka-2$ cannot match kafka-accounting-1 the way a bare prefix would.
[ -n "$BROKERS" ] && [ -n "$(printf '%s' "$BROKERS" | tr -d '[:space:]')" ] || BROKERS=$(
    for name in kafka kafka-2 kafka-3; do
        docker ps --filter "name=^${name}$" --filter "status=running" --format '{{.Names}}'
    done | sort)

[ -n "$BROKERS" ] || { echo "no running kafka container found; start the demo first" >&2; exit 1; }
BROKER_COUNT=$(echo "$BROKERS" | wc -l | tr -d ' ')
NETWORK=$(docker inspect "$(echo "$BROKERS" | head -1)" \
    --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')
BOOTSTRAP=$(echo "$BROKERS" | sed 's/$/:9092/' | paste -sd, -)
FIRST_BROKER=$(echo "$BROKERS" | head -1)
REPLICATION=$BROKER_COUNT
[ "$REPLICATION" -gt 3 ] && REPLICATION=3

PROM=$(docker ps --filter "label=com.docker.compose.service=prometheus" \
    --filter "status=running" --format '{{.Names}}' | head -1)
[ -n "$PROM" ] || PROM=$(docker ps --filter "name=^prometheus$" --filter "status=running" \
    --format '{{.Names}}' | head -1)

cli() {
    tool=$1
    shift
    docker exec "$FIRST_BROKER" "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@" 2>/dev/null
}

# Prometheus answers over HTTP inside its own container, so no host port is needed and
# PROMETHEUS_HOST_PORT can be remapped without breaking this.
promq() {
    [ -n "$PROM" ] || { echo ""; return; }
    encoded=$(printf '%s' "$1" | sed 's/ /%20/g; s/{/%7B/g; s/}/%7D/g; s/"/%22/g; s/(/%28/g; s/)/%29/g; s/>/%3E/g; s/-/%2D/g; s/+/%2B/g; s/,/%2C/g; s/=/%3D/g; s/\[/%5B/g; s/\]/%5D/g; s|/|%2F|g')
    # Pull the sample straight out of the first "value":[<ts>,"<n>"] pair. Trimming the
    # envelope with sed first does not work: the earliest ] in the response is the one
    # closing that very array, so cutting at it discards the number being read.
    docker exec "$PROM" wget -qO- "http://localhost:9090/api/v1/query?query=$encoded" 2>/dev/null \
        | grep -o '"value":\[[0-9.]*,"[^"]*"\]' | head -1 | sed 's/.*,"\([^"]*\)"\]/\1/'
}

# Present, but with no series, is the answer for a metric nothing has produced yet --
# and it is also what a misspelled name gives. The names scenario relies on that.
metric_exists() {
    [ -n "$(promq "$1")" ]
}

pass() { printf '  PASS  %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; FAILURES=$((FAILURES + 1)); }

VICTIM=""
cleanup() {
    # A victim killed by this script is restarted even when the run is interrupted
    # in the middle, so an aborted test does not leave the cluster a broker short.
    [ -n "$VICTIM" ] && docker start "$VICTIM" >/dev/null 2>&1 || true
    VICTIM=""
    cli kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "brokers:      $BROKER_COUNT ($(echo "$BROKERS" | paste -sd, -))"
echo "prometheus:   ${PROM:-not found}"
echo "scenario:     $SCENARIO"
echo "settle:       ${SETTLE}s (receiver collection_interval is 10s)"
echo

if [ -z "$PROM" ]; then
    echo "SKIP: prometheus is not running, so the metric half cannot be checked."
    echo "      Start the demo with the observability profile, e.g. make start."
    exit 0
fi

cli kafka-topics.sh --create --if-not-exists --topic "$TOPIC" \
    --partitions "$PARTITIONS" --replication-factor "$REPLICATION" >/dev/null 2>&1 || true
seq 1 200 | docker exec -i "$FIRST_BROKER" /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" >/dev/null 2>&1 || true

# ---------------------------------------------------------------- names

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "names" ]; then
    echo "== metric names =="
    echo "Every name the metrics manual documents, checked against what actually arrived."
    sleep "$SETTLE"
    for metric in kafka_brokers kafka_topic_partitions \
        kafka_partition_current_offset_ratio kafka_partition_oldest_offset_ratio \
        kafka_partition_replicas kafka_partition_replicas_in_sync; do
        if metric_exists "$metric"; then pass "$metric present"; else fail "$metric missing"; fi
    done
    # The trap the manual warns about: the lag metric carries a ratio suffix because
    # the receiver declares it dimensionless, so the obvious name silently matches
    # nothing. Asserting the absence keeps the warning honest.
    if metric_exists "kafka_consumer_group_lag"; then
        fail "kafka_consumer_group_lag returned data; the _ratio note is now wrong"
    else
        pass "kafka_consumer_group_lag is empty (the _ratio trap still holds)"
    fi
    echo
fi

# ---------------------------------------------------------------- lag

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "lag" ]; then
    echo "== lag agrees between the CLI and Prometheus =="
    group="monitoring-test-lag"
    cli kafka-consumer-groups.sh --delete --group "$group" >/dev/null 2>&1 || true
    docker exec "$FIRST_BROKER" /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --group "$group" \
        --from-beginning --max-messages 50 --timeout-ms 20000 >/dev/null 2>&1 || true

    cli_lag=$(cli kafka-consumer-groups.sh --describe --group "$group" \
        | awk '$1=="'"$group"'" {s+=$6} END {print s+0}')
    sleep "$SETTLE"
    prom_lag=$(promq "sum(kafka_consumer_group_lag_ratio{group=\"$group\"})")
    prom_lag=${prom_lag%%.*}

    echo "  CLI lag total:        ${cli_lag:-none}"
    echo "  Prometheus lag total: ${prom_lag:-none}"
    if [ -n "$prom_lag" ] && [ "${cli_lag:-x}" = "$prom_lag" ]; then
        pass "the external view matches the CLI ($cli_lag records)"
    else
        # They are two samples of a moving number, so a mismatch is only meaningful
        # when nothing is producing. Report rather than assert equality blindly.
        fail "lag differs (CLI=${cli_lag:-none} prom=${prom_lag:-none}); re-run with a quiet topic"
    fi
    cli kafka-consumer-groups.sh --delete --group "$group" >/dev/null 2>&1 || true
    echo
fi

# ---------------------------------------------------------------- urp

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "urp" ]; then
    echo "== a broker failure, seen from both sides =="
    if [ "$BROKER_COUNT" -lt 3 ]; then
        echo "  SKIP: needs three brokers; this cluster has $BROKER_COUNT."
        echo "        Start them with: make start-kafka-cluster"
        echo
    else
        brokers_before=$(promq "kafka_brokers")
        urp_before=$(promq "count(kafka_partition_replicas - kafka_partition_replicas_in_sync > 0) or vector(0)")
        echo "  before:  kafka_brokers=${brokers_before:-?} under_replicated=${urp_before:-?}"
        [ "${urp_before%%.*}" = "0" ] && pass "healthy cluster reports zero under-replicated" \
            || fail "expected zero under-replicated before the kill, got ${urp_before:-none}"

        VICTIM=$(echo "$BROKERS" | tail -1)
        echo "  killing $VICTIM"
        docker kill "$VICTIM" >/dev/null

        # A killed broker is fenced by broker.session.timeout.ms (9s by default) plus
        # a heartbeat interval, not by replica.lag.time.max.ms -- measured at ~11s.
        # The settle wait covers that as well as the scrape interval.
        sleep "$SETTLE"

        cli_urp=$(cli kafka-topics.sh --describe --under-replicated-partitions \
            | grep -c "Topic: $TOPIC" || true)
        cli_atmin=$(cli kafka-topics.sh --describe --at-min-isr-partitions \
            | grep -c "Topic: $TOPIC" || true)
        brokers_after=$(promq "kafka_brokers")
        urp_after=$(promq "count(kafka_partition_replicas - kafka_partition_replicas_in_sync > 0) or vector(0)")
        echo "  during:  kafka_brokers=${brokers_after:-?} under_replicated=${urp_after:-?}"
        echo "           CLI under-replicated=$cli_urp at-min-ISR=$cli_atmin (topic $TOPIC)"

        [ "$cli_urp" -gt 0 ] && pass "the CLI reports the topic under-replicated" \
            || fail "the CLI reported no under-replicated partition for $TOPIC"
        [ "${brokers_after%%.*}" -lt "${brokers_before%%.*}" ] 2>/dev/null \
            && pass "kafka_brokers fell ${brokers_before%%.*} -> ${brokers_after%%.*}" \
            || fail "kafka_brokers did not fall (${brokers_before:-none} -> ${brokers_after:-none})"
        [ "${urp_after%%.*}" -gt 0 ] 2>/dev/null \
            && pass "Prometheus reports ${urp_after%%.*} under-replicated partitions" \
            || fail "Prometheus still reports zero under-replicated"
        # RF=3 with minISR=2 leaves ISR=2 on one failure, which is at the minimum:
        # still writable, no headroom. That is the book's at-min-ISR warning.
        if [ "$REPLICATION" -ge 3 ]; then
            [ "$cli_atmin" -gt 0 ] && pass "at-min-ISR is also set (writable, no headroom)" \
                || echo "  note  at-min-ISR empty; the topic's min.insync.replicas may be 1"
        fi

        echo "  restarting $VICTIM"
        docker start "$VICTIM" >/dev/null
        VICTIM=""
        sleep "$SETTLE"
        urp_end=$(promq "count(kafka_partition_replicas - kafka_partition_replicas_in_sync > 0) or vector(0)")
        brokers_end=$(promq "kafka_brokers")
        echo "  after:   kafka_brokers=${brokers_end:-?} under_replicated=${urp_end:-?}"
        [ "${urp_end%%.*}" = "0" ] && pass "recovery is visible in the metrics" \
            || fail "under-replicated did not return to zero (${urp_end:-none})"
        echo
    fi
fi

echo "------------------------------------------------------------"
if [ "$FAILURES" -eq 0 ]; then
    echo "RESULT: all checks passed."
    echo
    echo "Both halves of chapter 13 agree: the CLI names the partitions, and the"
    echo "metrics say how many there are. The CLI counts internal topics and the"
    echo "receiver does not, so the two totals differ by design -- compare each"
    echo "against itself over time, not against the other."
else
    echo "RESULT: $FAILURES check(s) failed."
    exit 1
fi
