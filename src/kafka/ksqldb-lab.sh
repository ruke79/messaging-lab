#!/bin/sh
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

# Drives the ksqlDB lab: chapters 8 to 12 of Mastering Kafka Streams and ksqlDB.
#
#   ./src/kafka/ksqldb-lab.sh run <file.sql>   run one of the lab's SQL files
#   ./src/kafka/ksqldb-lab.sh all              run 01 through 03 in order
#                                              (04 is separate: it needs `plugins` first)
#   ./src/kafka/ksqldb-lab.sh sql "<query>"    run one statement
#   ./src/kafka/ksqldb-lab.sh cli              an interactive ksqlDB prompt
#   ./src/kafka/ksqldb-lab.sh queries          the persistent queries and their state
#   ./src/kafka/ksqldb-lab.sh plugins          fetch the file connectors out of the Kafka image
#   ./src/kafka/ksqldb-lab.sh test             ksql-test-runner over the lab's cases
#   ./src/kafka/ksqldb-lab.sh drop             drop every stream, table and connector
#   ./src/kafka/ksqldb-lab.sh sink             what the file sink connector has written
#
# Needs compose.kafka-ksqldb.yaml to be up. See src/kafka/STREAM-PROCESSING-LAB.en.md.

set -eu

LAB_DIR=${KSQLDB_LAB_DIR:-/opt/ksqldb-lab}
SERVER=${KSQLDB_SERVER:-http://ksqldb-server:8088}
IMAGE=${KSQLDB_IMAGE:-confluentinc/ksqldb-cli:0.29.0}

usage() {
    sed -n '6,18p' "$0" | sed 's/^# \{0,1\}//'
}

running() {
    docker inspect ksqldb-server >/dev/null 2>&1 || {
        echo "ksqldb-server is not running; start compose.kafka-ksqldb.yaml first" >&2
        exit 1
    }
}

# The CLI is run as a one-shot container on the server's network rather than through the
# long-lived ksqldb-cli service, so that a script can be piped into it and the exit code
# means something.
ksql() {
    docker run --rm -i --network "$(network)" \
        -v "$(pwd)/src/kafka/ksqldb-lab:/opt/ksqldb-lab:ro" \
        "$IMAGE" ksql "$SERVER" "$@"
}

network() {
    docker inspect ksqldb-server \
        --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}'
}

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

case $COMMAND in
    run)
        [ $# -ge 1 ] || { echo "usage: ksqldb-lab.sh run <file.sql>" >&2; exit 2; }
        running
        echo "--- $1 ---"
        ksql --file "$LAB_DIR/$1"
        ;;

    all)
        running
        for file in 01-collections.sql 02-enrichment.sql 03-aggregations.sql; do
            echo
            echo "=== $file ==="
            ksql --file "$LAB_DIR/$file"
        done
        ;;

    sql)
        [ $# -ge 1 ] || { echo "usage: ksqldb-lab.sh sql \"<statement>\"" >&2; exit 2; }
        running
        printf '%s\n' "$1" | ksql
        ;;

    cli)
        running
        docker exec -it ksqldb-cli ksql "$SERVER"
        ;;

    queries)
        running
        printf 'SHOW QUERIES;\nSHOW STREAMS;\nSHOW TABLES;\n' | ksql
        ;;

    plugins)
        # The ksqlDB image ships no connector plugins at all -- only Connect's own test
        # doubles -- so `CREATE SINK CONNECTOR` fails with "Failed to find any class that
        # implements Connector". The file connectors are part of Kafka itself, so they
        # can be lifted straight out of the broker image into the plugin path that
        # connect.properties already points at.
        target=src/kafka/ksqldb-lab/plugins/connect-file
        mkdir -p "$target"
        # Not the demo's own Kafka version. ksqlDB 0.29 embeds Connect from Confluent
        # 7.5, and the plugin scanner silently ignores a connector jar built against a
        # much newer Connect API -- the connector simply does not appear in the list of
        # available ones, with nothing in the log to say a jar was rejected.
        #
        # As root, because the Kafka image runs as an unprivileged user that cannot
        # write to a bind mount owned by whoever cloned this repository.
        docker run --rm --user root -v "$(pwd)/$target":/out \
            "${KSQLDB_CONNECT_IMAGE:-apache/kafka:3.7.2}" \
            sh -c 'cp /opt/kafka/libs/connect-file-*.jar /out/'
        ls -l "$target"
        echo "restart ksqldb-server to pick these up"
        ;;

    test)
        # The test runner needs no Kafka at all: it drives the same topology through a
        # simulated runtime, which is why it is the fastest check in the whole lab.
        for case_dir in src/kafka/ksqldb-lab/tests/*/; do
            name=$(basename "$case_dir")
            echo "--- $name ---"
            docker run --rm -v "$(pwd)/$case_dir":/case -w /case \
                confluentinc/ksqldb-server:0.29.0 \
                ksql-test-runner -s statements.sql -i input.json -o output.json 2>&1 \
                | grep -E '>>>|Test (passed|failed)' || true
        done
        ;;

    drop)
        running
        # Terminating the queries first is not optional: a stream that a persistent
        # query reads from cannot be dropped while that query is running.
        printf 'TERMINATE ALL;\n' | ksql || true
        printf 'DROP CONNECTOR IF EXISTS orders_to_file;\n' | ksql || true
        for name in sessions_by_country revenue_per_minute revenue_by_product; do
            printf 'DROP TABLE IF EXISTS %s DELETE TOPIC;\n' "$name" | ksql || true
        done
        for name in orders_usd orders_by_currency orders_catalogued; do
            printf 'DROP STREAM IF EXISTS %s DELETE TOPIC;\n' "$name" | ksql || true
        done
        printf 'DROP TABLE IF EXISTS currency_rates;\nDROP TABLE IF EXISTS product_catalog;\nDROP STREAM IF EXISTS orders_enriched;\n' | ksql || true
        ;;

    sink)
        running
        docker exec ksqldb-server sh -c \
            'wc -l /tmp/orders-usd.txt && tail -3 /tmp/orders-usd.txt' \
            || echo "nothing written yet"
        ;;

    -h|--help|help)
        usage
        ;;

    *)
        echo "unknown command: $COMMAND" >&2
        usage
        exit 2
        ;;
esac
