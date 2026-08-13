#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Reconciles what was accepted against what survived, under an injected fault.
#
# The Kafka version of this test compares the records a producer had acknowledged
# against the records a consumer read back, because the log is the ledger. There is
# no log here, so the ledger is assembled instead: Postgres knows what was accepted,
# what has been published and what was persisted, and the broker knows what is still
# queued, dead or unroutable. A scenario passes only when those agree.
#
#   ./test/reliability/run.sh                       # every scenario that applies
#   ./test/reliability/run.sh --scenario alarm
#   ./test/reliability/run.sh --orders 200 --scenario leader-loss
#   ./test/reliability/run.sh --scenario quorum-loss --dwell 60
#   ./test/reliability/run.sh --list
#
# Cluster scenarios are skipped rather than failed when only one node is running,
# so this is useful against either topology.

set -eu

# The management credentials and ports, rather than repeating them here.
. ./.env

ORDERS=100
SCENARIO=all
# How long the fault is left in place after the last order is placed. Without this
# the whole run is over in a couple of seconds and a fault injected a third of the
# way through barely overlaps it, so the system is never actually observed degraded.
DWELL=15
FAIL=0

COMPOSE_BASE="docker compose --env-file .env"
COMPOSE="$COMPOSE_BASE -f compose.yaml -f compose.scale.yaml -f compose.cluster.yaml"

SCENARIOS="none broker-restart consumer-kill alarm leader-loss quorum-loss partition poison"

usage() {
    echo "scenarios:"
    echo "  none            no fault, so a failure here is the harness or the code"
    echo "  broker-restart  restart the node the clients were using"
    echo "  consumer-kill   kill -9 a consumer holding unacknowledged messages"
    echo "  alarm           force a memory alarm, blocking every publisher"
    echo "  leader-loss     stop the node leading the queues (cluster only)"
    echo "  quorum-loss     stop two of three nodes (cluster only)"
    echo "  partition       split the cluster in two with everything still running (cluster only)"
    echo "  poison          a tenth of the orders cannot be parsed by anyone"
}

while [ $# -gt 0 ]; do
    case $1 in
        --scenario) SCENARIO=$2; shift 2 ;;
        --orders) ORDERS=$2; shift 2 ;;
        --dwell) DWELL=$2; shift 2 ;;
        --list) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

psql() {
    $COMPOSE_BASE exec -T orders-db psql -qtA -U orders -d orders -c "$1" 2>/dev/null | tr -d ' \r'
}

# Any node that answers, so the ledger can still be read while one is stopped.
ctl() {
    for node in rabbitmq rabbitmq2 rabbitmq3; do
        if out=$(docker exec "$node" rabbitmqctl "$@" 2>/dev/null); then
            printf '%s\n' "$out"
            return 0
        fi
    done
    return 1
}

depth() {
    ctl -q list_queues name messages 2>/dev/null \
        | awk -v q="$1" '$1==q{print $2+0; found=1} END{if(!found) print 0}'
}

# Deliveries counted by the broker rather than by grepping the consumer logs.
#
# The log route looked fine and was not: the json-file driver rotates at 5MB, so a
# delta taken as (total after - total before) silently understates a busy run once
# the earlier lines have been discarded. One scenario reported 20 deliveries for 60
# orders that had demonstrably all been handled.
#
# The broker's own counter turns out not to be a measurement basis across a fault
# either, which is why it is only *checked* in the scenarios that inject none. It lives
# on the node hosting the queue, so a restart or a leader move resets it, and this helper
# reads whichever node answers first -- so a before and an after can come from different
# nodes with different counters. Deltas then land anywhere: negative, or positive but
# understated (9 for a run that demonstrably handled 60).
#
# Two attempts at counting deliveries have now failed for two unrelated reasons: log
# rotation discards the evidence, and per-node counters reset under exactly the faults
# being tested. What holds in both cases is the Postgres ledger and the queue draining
# to zero, so those are what the checks below rest on.
api() {
    for port in "$RABBITMQ_MANAGEMENT_PORT" "$RABBITMQ_MANAGEMENT_PORT2" "$RABBITMQ_MANAGEMENT_PORT3"; do
        if out=$(curl -fsS -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" \
                "http://localhost:$port/api/$1" 2>/dev/null); then
            printf '%s' "$out"
            return 0
        fi
    done
    return 1
}

delivered() {
    api "queues/%2F/$1" 2>/dev/null | python3 -c \
        'import json,sys
try: print(json.load(sys.stdin).get("message_stats", {}).get("deliver_get", 0))
except Exception: print(0)' 2>/dev/null || echo 0
}

nodes_running() {
    docker ps --filter 'name=^rabbitmq[0-9]*$' --filter status=running --format '{{.Names}}' | sort
}

place() {
    body=$1
    curl -sS -o /dev/null -X POST localhost:8080/orders \
        -H 'Content-Type: application/json' -d "$body" 2>/dev/null
}

# --- fault injection -------------------------------------------------------

# The node leading the accounting queue, which is the one whose loss is a real event.
leader_node() {
    ctl -q list_queues name leader 2>/dev/null | awk '$1=="accounting"{sub(/^rabbit@/,"",$2); print $2}'
}

inject() {
    case $1 in
        none|poison) : ;;
        broker-restart)
            echo "    restarting rabbitmq"
            $COMPOSE restart rabbitmq >/dev/null 2>&1
            ;;
        consumer-kill)
            VICTIM=$(docker ps --filter 'name=accounting' --filter status=running --format '{{.Names}}' | head -1)
            echo "    kill -9 $VICTIM, which is holding prefetched messages"
            docker kill --signal=KILL "$VICTIM" >/dev/null 2>&1
            ;;
        alarm)
            echo "    forcing a memory alarm"
            ctl set_vm_memory_high_watermark 0 >/dev/null 2>&1
            ;;
        leader-loss)
            STOPPED=$(leader_node)
            echo "    stopping $STOPPED, which leads the accounting queue"
            $COMPOSE stop "$STOPPED" >/dev/null 2>&1
            ;;
        quorum-loss)
            STOPPED=$(leader_node)
            other=$(nodes_running | grep -v "^$STOPPED$" | head -1)
            STOPPED="$STOPPED $other"
            echo "    stopping $STOPPED, leaving one of three"
            $COMPOSE stop $STOPPED >/dev/null 2>&1
            ;;
        partition)
            # Nothing stops. Every node keeps running and keeps accepting AMQP; they
            # simply cannot see each other, which is the case a stopped node cannot
            # imitate and the only one cluster_partition_handling is about.
            echo "    splitting the cluster, with every node still running"
            ./test/partition.sh split >/dev/null 2>&1
            ;;
    esac
}

# Undo the fault so the system can converge, which is the part being measured:
# a fault that is never repaired only proves that nothing was lost yet.
repair() {
    case $1 in
        alarm)
            echo "    clearing the alarm"
            ctl set_vm_memory_high_watermark 0.6 >/dev/null 2>&1
            ;;
        leader-loss|quorum-loss)
            echo "    starting $STOPPED again"
            $COMPOSE start $STOPPED >/dev/null 2>&1
            ;;
        partition)
            # Healing is where autoheal acts, and it restarts nodes -- including ones
            # that were on the majority side -- so convergence takes longer here.
            echo "    restoring the link; autoheal now picks a winner and restarts the rest"
            ./test/partition.sh heal >/dev/null 2>&1
            ;;
        consumer-kill)
            # The restart policy does not cover this. docker kill goes through the same
            # daemon path as docker stop, which records the container as stopped on
            # purpose, so restart: unless-stopped leaves it down -- and an injector that
            # assumes otherwise quietly removes a consumer for the rest of the run.
            echo "    starting $VICTIM again, which the restart policy will not do"
            docker start "$VICTIM" >/dev/null 2>&1
            ;;
        *) : ;;
    esac
}

# --- one scenario ----------------------------------------------------------

converged() {
    [ "$(psql 'select count(*) from outbox where published_at is null;')" -eq 0 ] || return 1
    for q in accounting notify accounting.retry.5s accounting.retry.30s accounting.retry.5m; do
        [ "$(depth $q)" -eq 0 ] || return 1
    done
    return 0
}

run_scenario() {
    scenario=$1
    poison_every=0
    [ "$scenario" = poison ] && poison_every=10

    nodes=$(nodes_running | wc -l | tr -d ' ')
    case $scenario in
        leader-loss|quorum-loss|partition)
            if [ "$nodes" -lt 3 ]; then
                printf '%-15s SKIP  needs three nodes, %s running (make start-cluster)\n' "$scenario" "$nodes"
                return 0
            fi ;;
    esac

    # Counting messages proves nothing about a queue that is not replicated where you
    # think it is. Membership is fixed when the queue is declared, so a topology
    # declared before the cluster finished forming gives every queue one member --
    # and it still passes every message count in this file.
    if [ "$nodes" -gt 1 ]; then
        thin=$(ctl -q list_queues name members 2>/dev/null \
            | awk -v n="$nodes" 'NR>1 { c = gsub(/rabbit@/, "rabbit@"); if (c < n) print $1 " has " c }')
        if [ -n "$thin" ]; then
            echo "=== $scenario ==="
            echo "    FAIL under-replicated with $nodes nodes running:"
            printf '%s\n' "$thin" | sed 's/^/      /'
            echo "    repair it with make grow-queues"
            printf '%-15s FAIL\n\n' "$scenario"
            FAIL=1
            return 0
        fi
    fi

    echo "=== $scenario ==="

    before_orders=$(psql 'select count(*) from orders;')
    before_entries=$(psql 'select count(*) from accounting_entry;')
    before_dead=$(depth orders.dead)
    before_unroutable=$(depth orders.unroutable)
    before_delivered=$(delivered accounting)
    before_notifies=$(delivered notify)

    accepted=0
    poisoned=0
    started=$(date +%s)
    i=0
    while [ "$i" -lt "$ORDERS" ]; do
        i=$((i + 1))
        if [ "$poison_every" -gt 0 ] && [ $((i % poison_every)) -eq 0 ]; then
            body="{\"customerId\":\"rel-$i\",\"amountUnits\":$i,\"poison\":true}"
            poisoned=$((poisoned + 1))
        else
            body="{\"customerId\":\"rel-$i\",\"amountUnits\":$i}"
        fi
        # The API returning anything other than 202 means the order was not accepted,
        # and an order that was never accepted is not owed to anyone.
        if place "$body"; then
            accepted=$((accepted + 1))
        fi
        [ "$i" -eq $((ORDERS / 3)) ] && inject "$scenario"
    done

    # Hold the fault, so the pipeline is observed running degraded rather than only
    # surviving a blip. The outbox is sampled throughout and the peak kept, because
    # the depth at the end of the fault only shows what had not recovered yet, which
    # for a fast fault is nothing at all.
    stranded=0
    if [ "$scenario" != none ] && [ "$scenario" != poison ] && [ "$DWELL" -gt 0 ]; then
        echo "    holding the fault for ${DWELL}s"
        held=0
        while [ "$held" -lt "$DWELL" ]; do
            now=$(psql 'select count(*) from outbox where published_at is null;')
            [ "$now" -gt "$stranded" ] && stranded=$now
            sleep 1
            held=$((held + 1))
        done
    else
        stranded=$(psql 'select count(*) from outbox where published_at is null;')
    fi

    repair "$scenario"

    waited=0
    while ! converged; do
        sleep 2
        waited=$((waited + 2))
        if [ "$waited" -gt 240 ]; then
            echo "    did not converge within ${waited}s"
            break
        fi
    done
    elapsed=$(( $(date +%s) - started ))

    recorded=$(( $(psql 'select count(*) from orders;') - before_orders ))
    persisted=$(( $(psql 'select count(*) from accounting_entry;') - before_entries ))
    unpublished=$(psql 'select count(*) from outbox where published_at is null;')
    dead=$(( $(depth orders.dead) - before_dead ))
    unroutable=$(( $(depth orders.unroutable) - before_unroutable ))
    delivered_accounting=$(( $(delivered accounting) - before_delivered ))
    notifies=$(( $(delivered notify) - before_notifies ))

    # accounting and notify each reject a poison order, so it lands in the dead
    # letter queue twice.
    expect_dead=$((poisoned * 2))
    expect_persisted=$((accepted - poisoned))

    printf '    accepted %s, recorded %s, persisted %s, dead %s (expected %s)\n' \
        "$accepted" "$recorded" "$persisted" "$dead" "$expect_dead"
    # What the broker delivered minus what was recorded and what was rejected is what
    # idempotency absorbed, which no table can show: a duplicate is never stored.
    absorbed=$(( delivered_accounting - persisted - poisoned ))
    printf '    unpublished %s, unroutable %s\n' "$unpublished" "$unroutable"
    if [ "$scenario" = none ] || [ "$scenario" = poison ]; then
        printf '    delivered to accounting %s, of which %s were duplicates it absorbed\n' \
            "$delivered_accounting" "$absorbed"
        printf '    delivered to notify %s, which does not deduplicate\n' "$notifies"
    else
        printf '    delivered to accounting %s, to notify %s (indicative only: the broker\n' \
            "$delivered_accounting" "$notifies"
        printf '    counters reset under this fault, so these are not comparable)\n'
    fi
    if [ "$scenario" = none ] || [ "$scenario" = poison ]; then
        printf '    in the outbox when the last order was placed: %s\n' "$stranded"
    else
        printf '    most stranded in the outbox at once: %s\n' "$stranded"
    fi
    printf '    converged in %ss\n' "$elapsed"

    ok=0
    check() {
        if [ "$2" = "$3" ]; then
            return 0
        fi
        echo "    FAIL $1: expected $3, got $2"
        ok=1
    }
    # Every accepted order is in the orders table: the API answers only after the
    # transaction that writes both it and its outbox row has committed.
    check "accepted orders were all recorded" "$recorded" "$accepted"
    # Nothing may be left stranded in the outbox once the fault is repaired.
    check "outbox drained" "$unpublished" 0
    # Every order that could be handled was, exactly once.
    check "orders persisted" "$persisted" "$expect_persisted"
    # Nothing was published with a routing key that matches no binding.
    check "nothing unroutable" "$unroutable" 0
    # Both consumers reject a poison order, and neither loses it.
    check "poison orders dead lettered" "$dead" "$expect_dead"
    # notify keeps no records of its own, so the only evidence it did the work is the
    # broker's delivery count -- which is trustworthy only when nothing restarted. Under
    # a fault, what stands in for this is converged(): its queue reached zero, which it
    # cannot do without a consumer acknowledging every message.
    case $scenario in
        none|poison)
            if [ "$notifies" -lt "$expect_persisted" ]; then
                echo "    FAIL notify saw $notifies of $expect_persisted valid orders"
                ok=1
            fi ;;
    esac
    # A fault that blocks publishing has to be seen blocking it. If nothing was ever
    # stranded then the fault was repaired before it bit and the run proved nothing,
    # which is a failure of the test rather than of the code.
    case $scenario in
        alarm|quorum-loss)
            if [ "$stranded" -eq 0 ]; then
                echo "    FAIL the fault never blocked a publish: raise --dwell"
                ok=1
            fi ;;
    esac

    if [ "$ok" -eq 0 ]; then
        printf '%-15s PASS\n\n' "$scenario"
    else
        printf '%-15s FAIL\n\n' "$scenario"
        FAIL=1
    fi
}

# --- run -------------------------------------------------------------------

echo "reconciling $ORDERS orders per scenario"
echo "nodes running: $(nodes_running | paste -sd' ' -)"
echo

if [ "$SCENARIO" = all ]; then
    for scenario in $SCENARIOS; do
        run_scenario "$scenario"
    done
else
    run_scenario "$SCENARIO"
fi

if [ "$FAIL" -eq 0 ]; then
    echo "all scenarios reconciled"
else
    echo "at least one scenario did not reconcile" >&2
fi
exit "$FAIL"
