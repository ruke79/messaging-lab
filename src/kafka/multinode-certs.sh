#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0
#
# TLS material for a Kafka cluster whose brokers are on different machines.
#
# One CA, one keystore per broker, one truststore everyone trusts. The part that
# is easy to get wrong and silent until it is not: each broker's certificate has
# to carry the name its clients use in a subjectAltName. A client verifying a
# hostname -- which Kafka does by default, `ssl.endpoint.identification.algorithm`
# is `https` -- rejects a certificate whose SAN does not list the address it
# dialled, and the error it reports is a handshake failure, not a name mismatch.
#
# Usage, from the repository root:
#   ./src/kafka/multinode-certs.sh 1:kafka1.example.com:10.0.0.11 \
#                                  2:kafka2.example.com:10.0.0.12 \
#                                  3:kafka3.example.com:10.0.0.13
#
# Each argument is nodeid:advertised-name:ip. The name is what the brokers and
# clients put in their bootstrap and quorum settings, so it is the name that goes
# in the SAN; the IP goes in too, so dialling the address directly also works.
#
# Writes into secrets/kafka-multinode/ (git-ignored):
#   ca-cert ca-key                     the CA, which only this script needs
#   truststore.jks                     every broker and every client gets this
#   node<N>/keystore.jks               goes to that node and nowhere else
#   node<N>/truststore.jks ca-cert     the same trust material in both shapes: a
#                                      keystore for the Java clients, a PEM for the
#                                      Go and .NET ones
#   node<N>/.env.node                  the per-node settings, ready to copy
#
# Nothing here is a secret worth protecting in a demo, but the keys are real keys:
# the directory is ignored by git so a copy does not end up in a commit.
set -eu

OUT=${CERT_DIR:-secrets/kafka-multinode}
DAYS=${CERT_DAYS:-3650}
STORE_PASS=${KAFKA_SSL_STORE_PASSWORD:-kafka-store-secret}
KEY_PASS=${KAFKA_SSL_KEY_PASSWORD:-$STORE_PASS}

if [ $# -lt 1 ]; then
    sed -n '5,30p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
fi

for tool in keytool openssl; do
    command -v "$tool" >/dev/null 2>&1 || {
        echo "$tool not found. keytool ships with any JDK; openssl with the base system." >&2
        exit 1
    }
done

mkdir -p "$OUT"
cd "$OUT"

# The CA. Generated once and reused, so re-running this for a fourth broker does
# not invalidate the three that already trust it.
if [ ! -f ca-cert ]; then
    openssl req -new -x509 -nodes -days "$DAYS" \
        -keyout ca-key -out ca-cert -subj "/CN=kafka-multinode-ca" 2>/dev/null
    echo "ca-cert: created"
else
    echo "ca-cert: reusing the existing CA"
fi

# The truststore holds the CA, not the brokers: adding a broker later needs no
# change on any client.
if [ ! -f truststore.jks ]; then
    keytool -keystore truststore.jks -storepass "$STORE_PASS" -noprompt \
        -alias CARoot -importcert -file ca-cert >/dev/null
    echo "truststore.jks: created"
else
    echo "truststore.jks: reusing"
fi

for spec in "$@"; do
    id=$(printf '%s' "$spec" | cut -d: -f1)
    host=$(printf '%s' "$spec" | cut -d: -f2)
    ip=$(printf '%s' "$spec" | cut -d: -f3)
    case "$id:$host:$ip" in
        *::*|:*) echo "expected nodeid:host:ip, got '$spec'" >&2; exit 2 ;;
    esac

    dir="node$id"
    mkdir -p "$dir"
    ks="$dir/keystore.jks"
    rm -f "$ks"

    # The SAN is set twice on purpose: once here, so the keystore's own
    # certificate carries it, and once when the CA signs the request, because the
    # signed certificate replaces the first one and would otherwise lose it. That
    # second -extfile is the step people leave out.
    keytool -keystore "$ks" -storepass "$STORE_PASS" -keypass "$KEY_PASS" \
        -alias broker -validity "$DAYS" -genkeypair -keyalg RSA -keysize 2048 \
        -dname "CN=$host" -ext "SAN=DNS:$host,IP:$ip" >/dev/null

    keytool -keystore "$ks" -storepass "$STORE_PASS" -alias broker \
        -certreq -file "$dir/broker.csr" >/dev/null

    printf 'subjectAltName=DNS:%s,IP:%s\n' "$host" "$ip" > "$dir/san.ext"
    openssl x509 -req -CA ca-cert -CAkey ca-key -in "$dir/broker.csr" \
        -out "$dir/broker-signed.pem" -days "$DAYS" -CAcreateserial \
        -extfile "$dir/san.ext" 2>/dev/null

    # Order matters: the CA has to be in the keystore before the signed
    # certificate, or the import has no chain to attach it to.
    keytool -keystore "$ks" -storepass "$STORE_PASS" -noprompt \
        -alias CARoot -importcert -file ca-cert >/dev/null
    keytool -keystore "$ks" -storepass "$STORE_PASS" -keypass "$KEY_PASS" -noprompt \
        -alias broker -importcert -file "$dir/broker-signed.pem" >/dev/null

    rm -f "$dir/broker.csr" "$dir/san.ext" "$dir/broker-signed.pem"
    cp truststore.jks "$dir/truststore.jks"
    # The CA certificate on its own, beside the truststore, because the demo's Go
    # and .NET clients read a PEM file and cannot open a JKS. Only the public
    # certificate goes here -- ca-key stays where only this script can reach it.
    cp ca-cert "$dir/ca-cert"

    cat > "$dir/.env.node" <<ENV
# Node $id of the Kafka cluster. Copy this to .env.node beside the repository on
# $host and pass it with --env-file; see src/kafka/MULTI-NODE.md.
KAFKA_NODE_ID=$id
KAFKA_NODE_HOST=$host
KAFKA_BROKER_RACK=zone-$id
# The address the broker's own ports are published on. Not DOCKER_BIND_IP, which
# stays at 127.0.0.1 so the rest of the demo is not exposed with it.
KAFKA_BIND_IP=$ip
KAFKA_SSL_STORE_PASSWORD=$STORE_PASS
KAFKA_SSL_KEY_PASSWORD=$KEY_PASS
ENV
    echo "node$id: keystore.jks, truststore.jks and .env.node for $host ($ip)"
done

cat <<NOTE

Quorum voters, the same on every node -- put this in each .env.node:
KAFKA_QUORUM_VOTERS=$(for s in "$@"; do printf '%s@%s:9093,' "$(printf '%s' "$s" | cut -d: -f1)" "$(printf '%s' "$s" | cut -d: -f2)"; done | sed 's/,$//')

Cluster id, the same on every node, generated once:
KAFKA_CLUSTER_ID=$(head -c 16 /dev/urandom | base64 | tr '+/' '-_' | tr -d '=')

Bootstrap list for the demo's own clients, if you run them against this cluster
with compose.kafka-multinode-clients.yaml -- the same on every node:
KAFKA_CLUSTER_BOOTSTRAP=$(for s in "$@"; do printf '%s:9092,' "$(printf '%s' "$s" | cut -d: -f2)"; done | sed 's/,$//')
NOTE
