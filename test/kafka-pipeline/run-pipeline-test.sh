#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# The dead letter path, as a test.
#
# Chapter 9 is the one chapter whose demo material was only ever exercised by
# hand: produce something unparseable, look at the logs, squint at
# orders.dlq. The contract underneath it is precise enough to assert --
# a record that cannot be parsed is moved aside once per consumer group,
# carrying the headers it arrived with plus where it came from, and the
# partition keeps moving. That last part is the whole reason a dead letter
# topic exists, and it is the part a log grep never checks.
#
#   ./test/kafka-pipeline/run-pipeline-test.sh
#   ./test/kafka-pipeline/run-pipeline-test.sh --scenario headers
#   ./test/kafka-pipeline/run-pipeline-test.sh --list
#
# Scenarios:
#   poison   an unparseable record is dead-lettered once per consumer group --
#            not once in total, because each group fails it independently
#   headers  the DLQ record keeps the original key, value and headers, and adds
#            demo.dlq.origin pointing at coordinates that really hold it
#   offsets  the poisoned partition keeps moving: every group commits past the
#            record instead of retrying it forever
#   valid    the negative control -- a well-formed OrderResult is consumed and
#            nothing reaches the DLQ, so the DLQ is not a catch-all
#   retry    the other kind of failure: with the database stopped, accounting
#            retries the order every five seconds and holds its offset instead
#            of dead-lettering it, then catches up when the database returns
#   all      all of the above (default)
#
# This one writes to the demo's real orders topic, because the consumers under
# test are the demo's own. The records it writes are junk by design and every
# scenario proves the pipeline survives them; nothing is deleted afterwards, so
# orders.dlq keeps the evidence. Each run tags its records with a nonce and only
# ever looks at its own. The retry scenario stops astronomy-db for about twenty
# seconds and restarts it even when interrupted; it skips when accounting or the
# database is not running.

set -eu

SCENARIO=all
TOPIC=${KAFKA_TOPIC:-orders}
DLQ=${KAFKA_TOPIC_DLQ:-$TOPIC.dlq}
FAILURES=0
NONCE=$(date +%s)-$$
# A fixed, valid W3C traceparent. The point is not that it is live but that
# whatever the producer set arrives intact on the far side, which is what makes
# a DLQ record findable in Jaeger next to the trace that produced it.
TRACEPARENT=00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01

while [ $# -gt 0 ]; do
    case $1 in
        --scenario) SCENARIO=$2; shift 2 ;;
        --list)
            sed -n '/^# Scenarios:/,/^#   all/p' "$0" | sed 's/^# \{0,1\}//'
            exit 0 ;;
        -h|--help)
            sed -n '5,39p' "$0" | sed 's/^# \{0,1\}//'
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
FIRST_BROKER=$(echo "$BROKERS" | head -1)
BOOTSTRAP=$(echo "$BROKERS" | sed 's/$/:9092/' | paste -sd, -)

# The two containers the retry scenario touches, found the same way.
by_service() {
    docker ps --filter "label=com.docker.compose.service=$1" --filter "status=running" \
        --format '{{.Names}}' | head -1
}
by_name() {
    docker ps --filter "name=^$1$" --filter "status=running" --format '{{.Names}}' | head -1
}
DB=$(by_service astronomy-db); [ -n "$DB" ] || DB=$(by_name astronomy-db)
ACCT=$(by_service accounting);  [ -n "$ACCT" ] || ACCT=$(by_name accounting)
DB_STOPPED=""

cleanup() {
    [ -n "$DB_STOPPED" ] && docker start "$DB_STOPPED" >/dev/null 2>&1 || true
    DB_STOPPED=""
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cli() {
    tool=$1
    shift
    docker exec "$FIRST_BROKER" "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@" 2>/dev/null
}

pass() { printf '  PASS  %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; FAILURES=$((FAILURES + 1)); }
note() { printf '  note  %s\n' "$1"; }

# Produce one record with headers and a key. The remaining arguments are the
# command that writes the value, so a record can carry raw bytes rather than
# text. The console producer reads stdin a line at a time, so every byte written
# has to avoid 0x0A and 0x0D -- see valid_order below, where that constraint
# decides the encoding.
produce() {
    headers=$1
    key=$2
    shift 2
    { printf '%s\t%s\t' "$headers" "$key"; "$@"; printf '\n'; } \
        | docker exec -i "$FIRST_BROKER" /opt/kafka/bin/kafka-console-producer.sh \
            --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
            --property parse.headers=true --property parse.key=true >/dev/null 2>&1
}

# Every record the DLQ holds, one per line:
#   Partition:N<TAB>Offset:N<TAB>k:v,k:v<TAB>key<TAB>value
# The console consumer ends on an idle timeout and calls that an error, which is
# why the exit status is ignored; only the formatted lines are read.
dlq_dump() {
    docker exec "$FIRST_BROKER" /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$DLQ" --from-beginning \
        --timeout-ms "${1:-4000}" \
        --property print.headers=true --property print.key=true \
        --property print.partition=true --property print.offset=true 2>/dev/null \
        | grep '^Partition:' || true
}

# The DLQ records this run produced, found by the key it stamped on them.
dlq_for_key() { dlq_dump "${2:-4000}" | awk -F'\t' -v k="$1" '$4 == k'; }

wait_dlq() {
    key=$1
    want=$2
    limit=${3:-40}
    waited=0
    while [ "$waited" -lt "$limit" ]; do
        found=$(dlq_for_key "$key" 3000)
        n=$(printf '%s' "$found" | grep -c . || true)
        [ "$n" -ge "$want" ] && { printf '%s\n' "$found"; return 0; }
        waited=$((waited + 4))
    done
    printf '%s\n' "${found:-}"
}

header_of() { printf '%s\n' "$1" | sed -n "s/.*${2}:\([^,	]*\).*/\1/p"; }

# One record read straight off a partition at a known offset.
read_at() {
    docker exec "$FIRST_BROKER" /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$1" --partition "$2" --offset "$3" \
        --max-messages 1 --timeout-ms 10000 2>/dev/null | head -1
}

# The groups actually consuming the topic right now. Discovered rather than
# hardcoded: the demo runs accounting and fraud-detection, but a fork may run
# one, or neither, and the DLQ record count is one per group either way.
# "orders:" cannot match an assignment to "orders.dlq", so a plain substring is
# enough to tell the two apart.
live_groups() {
    for g in $(cli kafka-consumer-groups.sh --list | grep -v '^$'); do
        cli kafka-consumer-groups.sh --describe --group "$g" --members --verbose \
            | grep -q "${TOPIC}:" && echo "$g"
    done
    return 0
}

# CURRENT-OFFSET and LAG for one group on one partition of the topic.
group_offset() {
    cli kafka-consumer-groups.sh --describe --group "$1" \
        | awk -v t="$TOPIC" -v p="$2" '$2 == t && $3 == p { print $4 }' | head -1
}
group_lag() {
    cli kafka-consumer-groups.sh --describe --group "$1" \
        | awk -v t="$TOPIC" -v p="$2" '$2 == t && $3 == p { print $6 }' | head -1
}

# A well-formed OrderResult, hand-encoded because the console producer is
# line-based and every field tag it would otherwise need is a line terminator:
# order_id is field 1 (tag 0x0A) and so is Money.currency_code and
# Address.street_address, while a 13-byte string would need length 0x0D. So this
# record sets the fields whose tags and lengths avoid both, which is enough for
# both consumers -- fraud-detection only parses, and accounting reads
# shipping_cost and shipping_address, which are present.
#
#   field 2 shipping_tracking_id = "pipeline-test-N" (0x12 0x0F ...)
#   field 3 shipping_cost        = Money{units: 1}   (0x1A 0x02 0x10 0x01)
#   field 4 shipping_address     = Address{city, state, country, zip_code}
valid_order() {
    printf '\022\017pipeline-test-1\032\002\020\001\042\032\022\011Testville\032\002TS\042\002TC\052\00500000'
}

echo "broker:       $FIRST_BROKER"
echo "topics:       $TOPIC -> $DLQ"
echo "scenario:     $SCENARIO"

PARTITIONS=$(cli kafka-topics.sh --describe --topic "$TOPIC" \
    | sed -n 's/.*Partition: \([0-9]*\).*/\1/p' | sort -n | paste -sd' ' -)
GROUPS=$(live_groups)
GROUP_COUNT=$(printf '%s' "$GROUPS" | grep -c . || true)
echo "consumers:    ${GROUP_COUNT} group(s)$([ -n "$GROUPS" ] && echo ": $(echo "$GROUPS" | paste -sd, -)")"
echo

if [ "$GROUP_COUNT" -eq 0 ]; then
    echo "SKIP: nothing is consuming $TOPIC, so nothing can dead-letter a record."
    echo "      Start the demo's consumers with: make start"
    exit 0
fi

POISON_KEY=""
POISON_DLQ=""

# Produce the poison once and let the later scenarios reuse it, so a full run
# does not put four unparseable records through the pipeline to make one point.
poison_once() {
    [ -n "$POISON_KEY" ] && return 0
    POISON_KEY="poison-$NONCE"
    POISON_VALUE="not-an-orderresult-$NONCE"
    produce "traceparent:$TRACEPARENT,demo.pipeline.nonce:$NONCE" "$POISON_KEY" \
        printf '%s' "$POISON_VALUE"
    POISON_DLQ=$(wait_dlq "$POISON_KEY" "$GROUP_COUNT" 40)
}

# ---------------------------------------------------------------- poison

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "poison" ]; then
    echo "== one poisoned record, one DLQ record per group =="
    poison_once
    n=$(printf '%s' "$POISON_DLQ" | grep -c . || true)
    echo "  produced 1 record to $TOPIC, $DLQ gained $n"
    consumers=$(printf '%s\n' "$POISON_DLQ" | while IFS='	' read -r _ _ h _ _; do
        header_of "$h" 'demo\.dlq\.consumer'
    done | sort | paste -sd, -)
    echo "  demo.dlq.consumer: ${consumers:-none}"
    # The count is the claim worth making. A dead letter topic is not a queue of
    # bad records, it is a queue per consumer that failed them, and a group added
    # later fails the same record again.
    [ "$n" = "$GROUP_COUNT" ] \
        && pass "$GROUP_COUNT group(s) consuming, $n DLQ record(s) -- one each" \
        || fail "expected $GROUP_COUNT DLQ record(s) for $GROUP_COUNT group(s), got $n"
    want=$(printf '%s\n' "$GROUPS" | sort | paste -sd, -)
    [ "$consumers" = "$want" ] \
        && pass "and each names itself: $want" \
        || fail "expected demo.dlq.consumer '$want', got '${consumers:-none}'"
    echo
fi

# ---------------------------------------------------------------- headers

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "headers" ]; then
    echo "== what a DLQ record carries =="
    poison_once
    if [ -z "$(printf '%s' "$POISON_DLQ" | grep -c . || true)" ] || \
       [ "$(printf '%s' "$POISON_DLQ" | grep -c . || true)" = "0" ]; then
        fail "no DLQ record to inspect"
    else
        first=$(printf '%s\n' "$POISON_DLQ" | head -1)
        headers=$(printf '%s' "$first" | cut -f3)
        key=$(printf '%s' "$first" | cut -f4)
        value=$(printf '%s' "$first" | cut -f5)
        origin=$(header_of "$headers" 'demo\.dlq\.origin')
        tp=$(header_of "$headers" 'traceparent')
        echo "  demo.dlq.origin: ${origin:-none}"
        echo "  key: $key"

        [ "$key" = "$POISON_KEY" ] \
            && pass "the key survives, so the record still routes by the same partitioner" \
            || fail "expected key '$POISON_KEY', got '$key'"
        [ "$value" = "$POISON_VALUE" ] \
            && pass "the value is byte-for-byte what was produced" \
            || fail "expected value '$POISON_VALUE', got '$value'"
        [ "$tp" = "$TRACEPARENT" ] \
            && pass "traceparent came through, so the DLQ record joins the original trace" \
            || fail "expected traceparent '$TRACEPARENT', got '${tp:-none}'"

        # demo.dlq.origin is only worth anything if it really points at the
        # record, so follow it rather than pattern-matching it.
        case $origin in
            "$TOPIC-"*"@"*)
                part=$(printf '%s' "$origin" | sed "s/^$TOPIC-//;s/@.*//")
                off=$(printf '%s' "$origin" | sed 's/.*@//')
                back=$(read_at "$TOPIC" "$part" "$off")
                echo "  $TOPIC partition $part offset $off holds: $back"
                [ "$back" = "$POISON_VALUE" ] \
                    && pass "the coordinates in demo.dlq.origin resolve to the record itself" \
                    || fail "$TOPIC-$part@$off does not hold the poisoned record"
                ;;
            *) fail "demo.dlq.origin '$origin' is not $TOPIC-<partition>@<offset>" ;;
        esac

        # Every group failed the same record, so they must agree on where it was.
        origins=$(printf '%s\n' "$POISON_DLQ" | while IFS='	' read -r _ _ h _ _; do
            header_of "$h" 'demo\.dlq\.origin'
        done | sort -u | grep -c . || true)
        [ "$origins" = "1" ] \
            && pass "every group recorded the same origin" \
            || fail "groups disagree on demo.dlq.origin ($origins distinct values)"
    fi
    echo
fi

# ---------------------------------------------------------------- offsets

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "offsets" ]; then
    echo "== the poisoned partition keeps moving =="
    poison_once
    first=$(printf '%s\n' "$POISON_DLQ" | head -1)
    origin=$(header_of "$(printf '%s' "$first" | cut -f3)" 'demo\.dlq\.origin')
    part=$(printf '%s' "$origin" | sed "s/^$TOPIC-//;s/@.*//")
    off=$(printf '%s' "$origin" | sed 's/.*@//')
    if [ -z "$part" ] || [ -z "$off" ]; then
        fail "no origin to follow"
    else
        for g in $GROUPS; do
            # The commit is asynchronous on both consumers, so give it a moment
            # rather than reading the offset the instant the DLQ record lands.
            waited=0
            while [ "$waited" -lt 30 ]; do
                lag=$(group_lag "$g" "$part")
                [ "${lag:-1}" = "0" ] && break
                waited=$((waited + 2)); sleep 2
            done
            cur=$(group_offset "$g" "$part")
            echo "  $g: committed $cur on partition $part, lag ${lag:-?} (poison at offset $off)"
            [ "${lag:-1}" = "0" ] \
                && pass "$g is caught up -- the bad record did not stall the partition" \
                || fail "$g still lags ${lag:-?} on partition $part"
            [ "${cur:-0}" -gt "$off" ] \
                && pass "and it committed past offset $off rather than retrying it" \
                || fail "$g committed ${cur:-?}, which is not past the poisoned offset $off"
        done
        note "this is what the DLQ buys: one unparseable record costs one record, not a partition"
    fi
    echo
fi

# ---------------------------------------------------------------- valid

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "valid" ]; then
    echo "== a well-formed order is not dead-lettered =="
    vkey="valid-$NONCE"
    produce "demo.pipeline.nonce:$NONCE" "$vkey" valid_order
    # Wait for the groups to catch up first, so "no DLQ record" is a verdict on a
    # record that was actually consumed rather than one still in flight.
    waited=0
    while [ "$waited" -lt 30 ]; do
        behind=0
        for g in $GROUPS; do
            for p in $PARTITIONS; do
                l=$(group_lag "$g" "$p")
                [ -n "$l" ] && [ "$l" != "0" ] && behind=1
            done
        done
        [ "$behind" = "0" ] && break
        waited=$((waited + 2)); sleep 2
    done
    found=$(dlq_for_key "$vkey" 4000)
    n=$(printf '%s' "$found" | grep -c . || true)
    echo "  produced 1 parseable OrderResult, $DLQ gained $n"
    [ "$n" = "0" ] \
        && pass "nothing was dead-lettered -- the DLQ catches unparseable records, not all of them" \
        || fail "a valid OrderResult reached $DLQ ($n record(s))"
    [ "$behind" = "0" ] \
        && pass "and every group consumed it (lag 0 on every partition)" \
        || fail "a group is still behind, so the absence of a DLQ record proves nothing"
    echo
fi

# ---------------------------------------------------------------- retry

# Lag of a group summed over every partition of the topic; empty when the
# group reports nothing.
total_lag() {
    cli kafka-consumer-groups.sh --describe --group "$1" \
        | awk -v t="$TOPIC" '$2 == t { n += $6 } END { if (NR > 1) print n + 0 }'
}

if [ "$SCENARIO" = "all" ] || [ "$SCENARIO" = "retry" ]; then
    echo "== a failure that can recover is retried, not dead-lettered =="
    if ! printf '%s\n' "$GROUPS" | grep -qx accounting; then
        note "SKIP: accounting is not consuming $TOPIC, and the retry path is its"
    elif [ -z "$DB" ] || [ -z "$ACCT" ]; then
        note "SKIP: no running astronomy-db to stop (accounting has no database to lose)"
    else
        rkey="retry-$NONCE"
        docker stop "$DB" >/dev/null 2>&1
        DB_STOPPED=$DB
        echo "  stopped $DB, produced 1 parseable OrderResult"
        produce "demo.pipeline.nonce:$NONCE" "$rkey" valid_order
        # Three rounds of accounting's five-second retry delay.
        sleep 16
        stuck=$(cli kafka-consumer-groups.sh --describe --group accounting \
            | awk -v t="$TOPIC" '$2 == t && $6 != "0" { print $3 " " $4 " " $6 }' | head -1)
        part=$(printf '%s' "$stuck" | cut -d' ' -f1)
        cur=$(printf '%s' "$stuck" | cut -d' ' -f2)
        lag=$(printf '%s' "$stuck" | cut -d' ' -f3)
        retries=$(docker logs --since 25s "$ACCT" 2>&1 | grep -c 'retrying it' || true)
        dlq=$(dlq_for_key "$rkey" 4000 | grep -c . || true)
        echo "  16 s later: accounting logged $retries retries, partition ${part:-?} committed ${cur:-?} lag ${lag:-0}, $DLQ gained $dlq"
        [ "$retries" -ge 2 ] \
            && pass "accounting keeps retrying instead of giving up" \
            || fail "expected repeated retries in the log, saw $retries"
        [ -n "$stuck" ] \
            && pass "and holds its offset: lag $lag, nothing committed past the order" \
            || fail "lag is 0 everywhere, so the order was committed past while the database was down"
        # The distinction this scenario exists for. Parse failures above went to
        # the DLQ because no retry can fix them; this one is left where it is
        # because a retry can.
        [ "$dlq" = "0" ] \
            && pass "nothing reached $DLQ -- a recoverable failure is not a dead letter" \
            || fail "the order was dead-lettered ($dlq record(s)) although the failure was transient"
        for g in $GROUPS; do
            [ "$g" = accounting ] && continue
            l=$(total_lag "$g")
            [ "${l:-1}" = "0" ] \
                && pass "$g is unaffected (lag 0) -- the outage belongs to one consumer, not the topic" \
                || fail "$g lags ${l:-?} although it has no database"
        done

        docker start "$DB" >/dev/null 2>&1
        DB_STOPPED=""
        started=$(date +%s)
        waited=0
        while [ "$waited" -lt 120 ]; do
            l=$(total_lag accounting)
            [ "${l:-1}" = "0" ] && break
            waited=$((waited + 2)); sleep 2
        done
        dlq=$(dlq_for_key "$rkey" 4000 | grep -c . || true)
        echo "  started $DB: accounting lag ${l:-?} after $(( $(date +%s) - started )) s, $DLQ gained $dlq"
        [ "${l:-1}" = "0" ] \
            && pass "accounting caught up on its own once the database was back" \
            || fail "accounting still lags ${l:-?} after the database returned"
        [ "$dlq" = "0" ] \
            && pass "and still nothing in $DLQ: the order was processed late, not lost or moved aside" \
            || fail "the order reached $DLQ after recovery"
    fi
    echo
fi

echo "------------------------------------------------------------"
if [ "$FAILURES" -eq 0 ]; then
    echo "RESULT: all checks passed."
    echo
    echo "A record that cannot be parsed is moved aside once by each group that"
    echo "fails it, keeping its key, value and headers and gaining coordinates"
    echo "that resolve back to the original. Every group then commits past it, so"
    echo "the cost of a poisoned record is that record -- not the partition behind"
    echo "it, and not the records of anyone else reading the same topic. A failure"
    echo "that can recover is the opposite case: the offset waits, and nothing is"
    echo "moved aside."
else
    echo "RESULT: $FAILURES check(s) failed."
    exit 1
fi
