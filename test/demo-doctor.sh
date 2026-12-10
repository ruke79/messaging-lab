#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Checks that the demo is actually running, and reports the ways it usually is
# not. Every check here corresponds to a failure that has cost real debugging
# time: containers left in Created after an aborted start, containers still
# attached to a network that no longer exists, upstream images running instead
# of locally built ones, and a broker whose topics were wiped by a recreate.
#
#   ./test/demo-doctor.sh              check the demo
#   ./test/demo-doctor.sh --quick      skip the checks that take ~10s each
#
# Exit status is 0 when nothing failed, 1 when something did. Warnings do not
# change the exit status: they are things worth knowing that are legitimate in
# some setups.
#
# The compose file set defaults to what `make start` uses. Override it for a
# different profile:
#   COMPOSE_FILES="-f compose.yaml -f compose.full.yaml" ./test/demo-doctor.sh

set -eu

COMPOSE_FILES=${COMPOSE_FILES:-"-f compose.yaml -f compose.full.yaml -f compose.observability.yaml -f compose.extras.yaml"}
KAFKA_CONTAINER=${KAFKA_CONTAINER:-kafka}
TOPIC=${KAFKA_TOPIC:-orders}
DLQ_TOPIC=${KAFKA_TOPIC_DLQ:-$TOPIC.dlq}

# Reads a variable the way compose does: .env first, .env.override winning. The
# proxy's port is not always 8080 -- it moves when the host already uses that.
env_value() {
    value=""
    for file in .env .env.override; do
        [ -f "$file" ] || continue
        line=$(grep -E "^$1=" "$file" | tail -1 || true)
        [ -n "$line" ] && value=${line#*=}
    done
    printf '%s' "$value"
}
FRONTEND_URL=${FRONTEND_URL:-http://localhost:$(env_value ENVOY_PORT)}

# The compose project name, resolved the way compose resolves it: an explicit
# COMPOSE_PROJECT_NAME (environment, then env files) wins, and the default is the
# directory the demo was started from, normalized. It was hardcoded to
# "opentelemetry-demo" here once, which held exactly until someone cloned the fork
# under its own name -- every container then carried a different project label and
# a running demo looked like no demo at all.
project_name() {
    if [ -n "${COMPOSE_PROJECT_NAME:-}" ]; then
        printf '%s' "$COMPOSE_PROJECT_NAME"
        return
    fi
    from_env=$(env_value COMPOSE_PROJECT_NAME)
    if [ -n "$from_env" ]; then
        printf '%s' "$from_env"
        return
    fi
    basename "$PWD" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]//g'
}
PROJECT=$(project_name)

QUICK=no
[ "${1:-}" = "--quick" ] && QUICK=yes

failures=0
warnings=0

pass() { printf '  \033[32mPASS\033[0m  %s\n' "$1"; }
warn() { printf '  \033[33mWARN\033[0m  %s\n' "$1"; warnings=$((warnings + 1)); }
fail() { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; failures=$((failures + 1)); }
note() { printf '        %s\n' "$1"; }
section() { printf '\n%s\n' "$1"; }

compose() {
    # shellcheck disable=SC2086
    docker compose $COMPOSE_FILES "$@"
}

# Containers are found by the compose project label rather than by name, so a
# service scaled to several replicas is seen as all of them.
demo_containers() {
    docker ps --all --filter "label=com.docker.compose.project=$PROJECT" \
        --format '{{.Names}}' 2>/dev/null
}

inspect() {
    docker inspect "$1" --format "$2" 2>/dev/null || echo ""
}

section "Docker"
if ! docker info >/dev/null 2>&1; then
    fail "cannot reach the Docker daemon"
    printf '\nStopped: nothing else can be checked.\n'
    exit 1
fi
pass "daemon reachable"

section "Services"
running=$(demo_containers | wc -l | tr -d ' ')
if [ "$running" -eq 0 ]; then
    fail "no containers for compose project '$PROJECT'"
    note "start the demo with: make start"
    note "already running? The project name follows the directory the demo was"
    note "started from; if that differs, pass it: COMPOSE_PROJECT_NAME=<name> $0"
    printf '\nStopped: nothing else can be checked.\n'
    exit 1
fi
note "$running containers in project '$PROJECT'"

# Anything not Up is reported with the state that explains why. `Created` is the
# signature of an aborted start: a dependency never became healthy, so compose
# never started the services waiting behind it.
bad_state=0
for c in $(demo_containers); do
    state=$(inspect "$c" '{{.State.Status}}')
    case $state in
        running) ;;
        created)
            fail "$c is Created — the start aborted before reaching it"
            bad_state=1
            ;;
        restarting)
            fail "$c is Restarting — it is crash looping"
            note "  docker logs $c --tail 40"
            bad_state=1
            ;;
        exited)
            code=$(inspect "$c" '{{.State.ExitCode}}')
            fail "$c has Exited (code $code)"
            bad_state=1
            ;;
        *) warn "$c is $state" ;;
    esac
done
[ "$bad_state" -eq 0 ] && pass "every container is running"

section "Health checks"
unhealthy=0
checked=0
for c in $(demo_containers); do
    status=$(inspect "$c" '{{if .State.Health}}{{.State.Health.Status}}{{end}}')
    [ -z "$status" ] && continue
    checked=$((checked + 1))
    case $status in
        healthy) ;;
        starting) warn "$c is still starting" ;;
        unhealthy)
            fail "$c is unhealthy"
            note "  docker inspect $c --format '{{(index .State.Health.Log 0).Output}}'"
            unhealthy=1
            ;;
    esac
done
if [ "$checked" -eq 0 ]; then
    note "no service in this project defines a healthcheck"
elif [ "$unhealthy" -eq 0 ]; then
    pass "$checked services with a healthcheck report healthy"
fi

section "Restart loops"
looping=0
for c in $(demo_containers); do
    count=$(inspect "$c" '{{.RestartCount}}')
    [ -z "$count" ] && continue
    if [ "$count" -gt 3 ]; then
        warn "$c has restarted $count times"
        looping=1
    fi
done
[ "$looping" -eq 0 ] && pass "no container is restarting repeatedly"

# A container left over from an earlier `up` keeps the old network, which no
# longer has the other services on it. Name resolution then fails for everything
# it talks to, which surfaces far away as "no such host".
section "Network"
nets=$(for c in $(demo_containers); do
    inspect "$c" '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{"\n"}}{{end}}'
done | sort -u | grep -v '^$' || true)
net_count=$(printf '%s\n' "$nets" | grep -c . || true)
if [ "$net_count" -le 1 ]; then
    pass "every container is on one network ($(printf '%s' "$nets"))"
else
    warn "containers span $net_count networks — stale ones cause 'no such host'"
    printf '%s\n' "$nets" | while read -r n; do [ -n "$n" ] && note "$n"; done
    note "fix by recreating the stragglers: make stop && make start"
fi

section "Images"
# `make start` runs whatever image is already tagged locally, so a demo started
# without building first silently runs the upstream services rather than the
# ones this branch changed.
for svc in kafka checkout accounting fraud-detection shipping; do
    cid=$(docker ps --filter "label=com.docker.compose.project=$PROJECT" \
        --filter "label=com.docker.compose.service=$svc" --format '{{.Names}}' 2>/dev/null | head -1)
    [ -z "$cid" ] && continue
    image=$(inspect "$cid" '{{.Config.Image}}')
    created=$(docker image inspect "$image" --format '{{.Created}}' 2>/dev/null | cut -dT -f1)
    note "$svc → $image (built $created)"
done
note "if these predate your last source change, run: make build service=\"checkout accounting fraud-detection\""
note "shipping on an upstream :latest image can drift from this fork's checkout --"
note "a 400 on place-order is the symptom; make build service=shipping fixes the pair"

# The broker's log directory is on a named volume. Docker seeds an empty volume
# from the image, so an image without that directory leaves it root-owned while
# the broker runs as appuser, and formatting the metadata fails.
broker_permission_hint() {
    docker logs "$KAFKA_CONTAINER" 2>&1 | grep -q "AccessDeniedException: /tmp/kafka-logs" || return 0
    note "it cannot write /tmp/kafka-logs: the named volume is root-owned"
    note "the image needs that directory created in it, which this branch's does:"
    note "  make build service=kafka"
    note "then discard the volume that was created wrong:"
    note "  docker compose $COMPOSE_FILES down --volumes && ./test/demo-up.sh"
}

section "Kafka pipeline"
if ! docker inspect "$KAFKA_CONTAINER" >/dev/null 2>&1; then
    warn "no container named '$KAFKA_CONTAINER' — skipping the Kafka checks"
elif [ "$(inspect "$KAFKA_CONTAINER" '{{.State.Status}}')" != "running" ]; then
    # Reported here rather than skipped: a broker that cannot start is the most
    # consequential failure on this demo, and the Services section above names the
    # state without saying what to do about this particular cause.
    fail "the broker is $(inspect "$KAFKA_CONTAINER" '{{.State.Status}}'), so nothing downstream can work"
    broker_permission_hint
else
    # An empty topic list is a legitimate answer from a freshly wiped broker, so
    # the failure to distinguish is whether the call itself worked.
    if ! topics=$(docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server "$KAFKA_CONTAINER:9092" --list 2>/dev/null); then
        fail "the broker did not answer — it is still starting, or unreachable"
        broker_permission_hint
    else
        for t in "$TOPIC" "$DLQ_TOPIC"; do
            if printf '%s\n' "$topics" | grep -qx "$t"; then
                pass "topic $t exists"
            else
                fail "topic $t is missing"
                note "checkout provisions it at its own startup, so the broker was"
                note "wiped under a running checkout. Recover with:"
                note "  docker compose $COMPOSE_FILES up -d --force-recreate --no-deps checkout"
            fi
        done

        parts=$(docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server "$KAFKA_CONTAINER:9092" --describe --topic "$TOPIC" 2>/dev/null \
            | grep -c 'Partition:' || true)
        if [ "${parts:-0}" -eq 1 ]; then
            warn "$TOPIC has 1 partition — the upstream broker auto-created it"
            note "this branch's kafka image disables auto-creation and asks for 3"
        elif [ "${parts:-0}" -gt 1 ]; then
            pass "$TOPIC has $parts partitions"
        fi

        if [ "$QUICK" = no ]; then
            # awk rather than bc: bc is not always installed, and its absence here
            # would silently total zero and report a healthy pipeline as stalled.
            sum() {
                docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-get-offsets.sh \
                    --bootstrap-server "$KAFKA_CONTAINER:9092" --topic "$TOPIC" 2>/dev/null \
                    | awk -F: '{total += $3} END {print total + 0}'
            }
            first=$(sum)
            sleep 8
            second=$(sum)
            if [ "${second:-0}" -gt "${first:-0}" ]; then
                pass "orders are flowing ($first → $second in 8s)"
            else
                warn "no new orders in 8s (offset total stayed at $first)"
                note "checkout may be down, or the load generator idle"
            fi
        fi

        groups=$(docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server "$KAFKA_CONTAINER:9092" --list 2>/dev/null || true)
        for g in accounting fraud-detection; do
            if printf '%s\n' "$groups" | grep -qx "$g"; then
                members=$(docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-consumer-groups.sh \
                    --bootstrap-server "$KAFKA_CONTAINER:9092" --describe --group "$g" --members 2>/dev/null \
                    | grep -c "$g" || true)
                if [ "${members:-0}" -gt 0 ]; then
                    pass "consumer group $g has $members member(s)"
                else
                    fail "consumer group $g exists but has no members"
                    note "  its consumer is not running; docker logs $g"
                fi
            else
                warn "consumer group $g has not formed yet"
            fi
        done
    fi
fi

section "Frontend"
if command -v curl >/dev/null 2>&1; then
    # curl prints 000 and exits non-zero when it cannot connect, so the status is
    # read from the output rather than from the exit code.
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "$FRONTEND_URL" 2>/dev/null) || true
    code=${code:-000}
    case $code in
        200|30*) pass "$FRONTEND_URL answers $code" ;;
        000) fail "$FRONTEND_URL did not answer — frontend-proxy is not serving" ;;
        *) warn "$FRONTEND_URL answered $code" ;;
    esac
else
    warn "curl not found — skipping the frontend check"
fi

printf '\n'
if [ "$failures" -gt 0 ]; then
    printf '\033[31m%d failed\033[0m, %d warnings\n' "$failures" "$warnings"
    exit 1
fi
printf '\033[32mall checks passed\033[0m, %d warnings\n' "$warnings"
