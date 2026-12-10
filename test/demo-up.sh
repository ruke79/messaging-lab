#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Starts the demo without recreating what is already running.
#
# `make start` passes --force-recreate, which replaces every container even when
# nothing about it changed. That is slow, and on this demo it is destructive: the
# broker keeps its log directory inside the container, so recreating it discards
# every topic and every record. checkout only provisions `orders` and `orders.dlq`
# at its own startup, so a broker recreated under a running checkout stays empty
# and the whole pipeline goes quiet with nothing logging an obvious cause.
#
# This script starts the same file set with a plain `up -d`: containers that are
# already up and unchanged are left alone, and only what is missing gets created.
#
#   ./test/demo-up.sh                              the usual full + observability demo
#   ./test/demo-up.sh -f compose.kafka-data.yaml   with an extra overlay
#   ./test/demo-up.sh checkout                     one service, still without recreating
#
# Compose still recreates a container whose configuration or image actually
# changed, which is what you want after `make build`. To force the demo's own
# defaults back, use `make start`.

set -eu

COMPOSE_FILES=${COMPOSE_FILES:-"-f compose.yaml -f compose.full.yaml -f compose.observability.yaml -f compose.extras.yaml"}

# compose reads both env files by name, so the optional one has to exist.
[ -f .env.override ] || touch .env.override

# Reads a variable the way compose does: .env first, .env.override winning. Used
# for the URL printed at the end, which is wrong the moment someone moves the
# proxy's port to free 8080 on the host.
env_value() {
    value=""
    for file in .env .env.override; do
        [ -f "$file" ] || continue
        line=$(grep -E "^$1=" "$file" | tail -1 || true)
        [ -n "$line" ] && value=${line#*=}
    done
    printf '%s' "$value"
}

overlays=""
services=""
while [ $# -gt 0 ]; do
    case $1 in
        -f|--file)
            [ $# -ge 2 ] || { echo "$1 needs a compose file" >&2; exit 2; }
            overlays="$overlays -f $2"
            shift 2
            ;;
        -h|--help)
            awk 'NR > 4 { if (/^#/) { sub(/^# ?/, ""); print } else { exit } }' "$0"
            exit 0
            ;;
        *)
            services="$services $1"
            shift
            ;;
    esac
done

# shellcheck disable=SC2086
set -- --env-file .env --env-file .env.override $COMPOSE_FILES $overlays

printf 'starting without --force-recreate\n\n'
# shellcheck disable=SC2086
docker compose "$@" up --remove-orphans --detach $services

printf '\nOpenTelemetry Demo is running: http://localhost:%s\n' "$(env_value ENVOY_PORT)"
printf 'Check it with: ./test/demo-doctor.sh\n'
