#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0
#
# Preflight and status for a Kafka cluster spread over several machines.
#
# Everything here is about the three things that stop being free once the brokers
# are on different hosts: the address each one advertises, the credentials they
# authenticate with, and the certificate that proves a broker is the address it
# claims. A cluster misconfigured in any of those does not fail loudly -- it
# forms, or half-forms, and then hands out metadata that does not work.
#
# Usage, on each node, from the repository root:
#   ./src/kafka/multinode.sh check      # before starting the broker
#   ./src/kafka/multinode.sh status     # after
#   ./src/kafka/multinode.sh plan 1:kafka1:10.0.0.11 2:kafka2:10.0.0.12 3:kafka3:10.0.0.13
#
# `check` reads .env and .env.node the way compose does, so run it where they are.
set -eu

ENV_FILE=${ENV_FILE:-.env}
NODE_ENV_FILE=${NODE_ENV_FILE:-.env.node}
IMAGE=${KAFKA_CLI_IMAGE:-apache/kafka:4.3.1}

pass() { printf '  \033[32mOK\033[0m    %s\n' "$1"; }
warn() { printf '  \033[33mWARN\033[0m  %s\n' "$1"; warns=$((warns + 1)); }
bad()  { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; fails=$((fails + 1)); }
head2() { printf '\n\033[1m%s\033[0m\n' "$1"; }

load_env() {
    for f in "$ENV_FILE" "$NODE_ENV_FILE"; do
        [ -f "$f" ] || continue
        # Same subset compose reads: KEY=VALUE, no expansion, comments skipped.
        while IFS= read -r line; do
            case $line in ''|'#'*) continue ;; *=*) ;; *) continue ;; esac
            key=${line%%=*}
            case $key in *[!A-Za-z0-9_]*) continue ;; esac
            eval "$key=\${$key-\"\${line#*=}\"}"
            eval "export $key"
        done < "$f"
    done
}

cmd_check() {
    fails=0
    warns=0
    [ -f "$NODE_ENV_FILE" ] || { echo "no $NODE_ENV_FILE here. multinode-certs.sh writes one per node." >&2; exit 2; }
    load_env

    head2 "settings"
    for v in KAFKA_NODE_ID KAFKA_NODE_HOST KAFKA_BIND_IP KAFKA_QUORUM_VOTERS \
             KAFKA_CLUSTER_ID KAFKA_SSL_STORE_PASSWORD; do
        eval "val=\${$v:-}"
        if [ -n "$val" ]; then pass "$v=$val"; else bad "$v is not set"; fi
    done
    [ "${#KAFKA_CLUSTER_ID}" -eq 22 ] 2>/dev/null \
        && pass "KAFKA_CLUSTER_ID is 22 characters" \
        || bad "KAFKA_CLUSTER_ID must be 22 characters, the base64 of a 16 byte uuid"

    head2 "this node is the node this .env.node is for"
    # The classic multi-node mistake is copying the wrong node's file to a host:
    # everything then looks right and two brokers claim the same id.
    if ip -o addr show 2>/dev/null | grep -qw "${KAFKA_BIND_IP:-none}"; then
        pass "KAFKA_BIND_IP ${KAFKA_BIND_IP} is an address of this host"
    else
        bad "KAFKA_BIND_IP ${KAFKA_BIND_IP:-<unset>} is not an address of this host -- wrong .env.node?"
    fi
    case ",${KAFKA_QUORUM_VOTERS:-}," in
        *",${KAFKA_NODE_ID}@${KAFKA_NODE_HOST}:9093,"*)
            pass "this node is voter ${KAFKA_NODE_ID}@${KAFKA_NODE_HOST}:9093" ;;
        *) bad "KAFKA_QUORUM_VOTERS does not list ${KAFKA_NODE_ID}@${KAFKA_NODE_HOST}:9093" ;;
    esac

    head2 "tls material"
    dir=${KAFKA_SSL_DIR:-./secrets/kafka-multinode/node}${KAFKA_NODE_ID}
    for f in keystore.jks truststore.jks; do
        [ -r "$dir/$f" ] && pass "$dir/$f" || bad "$dir/$f is missing or unreadable"
    done
    if [ -r "$dir/keystore.jks" ]; then
        # The SAN has to carry the advertised name, or every client that verifies
        # the hostname -- the default -- fails the handshake and blames TLS.
        san=$(docker run --rm -v "$(cd "$dir" && pwd):/s:ro" "$IMAGE" \
                keytool -list -v -keystore /s/keystore.jks \
                -storepass "$KAFKA_SSL_STORE_PASSWORD" 2>/dev/null \
              | grep -A3 SubjectAlternativeName || true)
        if printf '%s' "$san" | grep -q "$KAFKA_NODE_HOST"; then
            pass "the certificate's SAN names $KAFKA_NODE_HOST"
        else
            bad "the certificate's SAN does not name $KAFKA_NODE_HOST; regenerate it"
        fi
    fi

    head2 "the other voters"
    echo "${KAFKA_QUORUM_VOTERS:-}" | tr ',' '\n' | while read -r voter; do
        [ -n "$voter" ] || continue
        hostport=${voter#*@}
        host=${hostport%:*}
        [ "$host" = "$KAFKA_NODE_HOST" ] && continue
        for port in 9092 9093; do
            if timeout 5 sh -c "echo > /dev/tcp/$host/$port" 2>/dev/null; then
                pass "$host:$port answers"
            else
                warn "$host:$port does not answer yet (fine if that node is not up)"
            fi
        done
    done

    printf '\n%s\n' "failed: $fails"
    [ "$fails" -eq 0 ] || exit 1
}

cmd_status() {
    load_env
    conf=$(mktemp)
    trap 'rm -f "$conf"' EXIT
    dir=${KAFKA_SSL_DIR:-./secrets/kafka-multinode/node}${KAFKA_NODE_ID}
    cat > "$conf" <<CONF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
ssl.truststore.location=/s/truststore.jks
ssl.truststore.password=${KAFKA_SSL_STORE_PASSWORD}
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="${KAFKA_ADMIN_PASSWORD:-admin-secret}";
CONF
    chmod a+r "$conf"
    run() {
        docker run --rm -v "$(cd "$dir" && pwd):/s:ro" -v "$conf:/s/client.properties:ro" \
            "$IMAGE" "/opt/kafka/bin/$1" --bootstrap-server "${KAFKA_NODE_HOST}:9092" \
            --command-config /s/client.properties "$@" 2>&1 | tail -n +2
    }
    head2 "brokers the cluster knows about"
    docker run --rm -v "$(cd "$dir" && pwd):/s:ro" -v "$conf:/s/client.properties:ro" "$IMAGE" \
        /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "${KAFKA_NODE_HOST}:9092" \
        --command-config /s/client.properties 2>/dev/null | grep -c "^.*id:" \
        | sed 's/^/  brokers answering: /'
    head2 "quorum"
    docker run --rm -v "$(cd "$dir" && pwd):/s:ro" -v "$conf:/s/client.properties:ro" "$IMAGE" \
        /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server "${KAFKA_NODE_HOST}:9092" \
        --command-config /s/client.properties describe --status 2>&1 | sed 's/^/  /'
    head2 "partitions that are not fully replicated"
    docker run --rm -v "$(cd "$dir" && pwd):/s:ro" -v "$conf:/s/client.properties:ro" "$IMAGE" \
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${KAFKA_NODE_HOST}:9092" \
        --command-config /s/client.properties --describe --under-replicated-partitions 2>&1 \
        | sed 's/^/  /'
    echo "  (nothing above means every partition has its replicas)"
}

cmd_plan() {
    [ $# -ge 1 ] || { echo "usage: $0 plan nodeid:host:ip ..." >&2; exit 2; }
    voters=$(for s in "$@"; do printf '%s@%s:9093,' "$(echo "$s" | cut -d: -f1)" "$(echo "$s" | cut -d: -f2)"; done | sed 's/,$//')
    cid=$(head -c 16 /dev/urandom | base64 | tr '+/' '-_' | tr -d '=')
    echo "Same on every node:"
    echo "  KAFKA_QUORUM_VOTERS=$voters"
    echo "  KAFKA_CLUSTER_ID=$cid"
    for s in "$@"; do
        id=$(echo "$s" | cut -d: -f1); host=$(echo "$s" | cut -d: -f2); ip=$(echo "$s" | cut -d: -f3)
        echo
        echo "On $host:"
        echo "  the repository, secrets/kafka-multinode/node$id/, and .env.node holding"
        echo "    KAFKA_NODE_ID=$id KAFKA_NODE_HOST=$host KAFKA_BIND_IP=$ip KAFKA_BROKER_RACK=zone-$id"
    done
}

case ${1:-} in
    check) shift; cmd_check "$@" ;;
    status) shift; cmd_status "$@" ;;
    plan) shift; cmd_plan "$@" ;;
    *)
        echo "usage: $0 <check|status|plan>"
        echo "  check    this node's settings, certificate and reachability, before starting"
        echo "  status   brokers, quorum and under-replicated partitions, after"
        echo "  plan     print what goes on each node, given nodeid:host:ip arguments"
        exit 2 ;;
esac
