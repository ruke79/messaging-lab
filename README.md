<!-- SPDX-License-Identifier: Apache-2.0 -->

# Kafka labs for the OpenTelemetry demo

> 日本語訳 (Japanese translations): every document has a `.ja.md` beside it —
> [README.ja.md](README.ja.md) ·
> [src/kafka/README](src/kafka/README.ja.md) ·
> [OPERATIONS](src/kafka/OPERATIONS.ja.md) ·
> [MULTI-NODE](src/kafka/MULTI-NODE.ja.md) ·
> [REPLICATION-LAB](src/kafka/REPLICATION-LAB.ja.md) ·
> [TRANSACTIONS-LAB](src/kafka/TRANSACTIONS-LAB.ja.md) ·
> [COMMITS-AND-OFFSETS](src/kafka/COMMITS-AND-OFFSETS.ja.md) ·
> [MULTI-THREADED-CONSUMER](src/kafka/MULTI-THREADED-CONSUMER.ja.md) ·
> [STREAM-PROCESSING-LAB](src/kafka/STREAM-PROCESSING-LAB.ja.md) ·
> [METRICS-MANUAL](src/kafka/METRICS-MANUAL.ja.md) ·
> [tools/grafana-shared](tools/grafana-shared/README.ja.md).
> `src/kafka/README.ja.md` and `STREAM-PROCESSING-LAB.ja.md` were made from an
> earlier revision of this bundle, so where they differ the English file is
> current; the others are translations of the current text.

Kafka worked through against the
[OpenTelemetry demo](https://github.com/open-telemetry/opentelemetry-demo)'s own
`orders` topic rather than a toy dataset: replication and ISR, transactions and
exactly-once, consumer threading models, Streams and ksqlDB, a cluster spread
over three machines, and what to do when any of it breaks.

This is not a fork of the demo. It holds only the parts that are this work —
new files, plus one patch for the demo's own files — so applying it starts from
whatever upstream commit you choose rather than from somebody else's copy of the
whole demo.

The RabbitMQ side of the same question — the same order domain, built on
RabbitMQ instead, so the interesting differences land in the messaging — is the
[`main`](../../tree/main) branch of this repository. The two branches share no
history: this one applies onto a checkout of the OpenTelemetry demo, and that
one is a project of its own.

## What's here

```text
compose.kafka-cluster.yaml           three brokers, rack aware, RF=3
compose.kafka-multinode.yaml         one broker per machine: real addresses, SASL_SSL
compose.kafka-multinode-clients.yaml the demo's own services against that cluster
compose.kafka-replication.yaml       replication factor vs min.insync.replicas
compose.kafka-transactions.yaml      the transactions lab
compose.kafka-consumer.yaml          the multi-threaded consumer lab
compose.kafka-consumer-jdk25.yaml    the same lab on JDK 25, for virtual threads
compose.kafka-streams.yaml           Kafka Streams
compose.kafka-streams-cluster.yaml   Streams across several instances
compose.kafka-ksqldb.yaml            ksqlDB
compose.kafka-ksqldb-cluster.yaml    ksqlDB with more than one server
compose.kafka-ksqldb-headless.yaml   ksqlDB headless mode
compose.kafka-secure.yaml            SASL/PLAIN, per-service principals, ACLs
compose.kafka-mirror.yaml            a second cluster + MirrorMaker 2
compose.kafka-scale.yaml             scaled consumer groups, for rebalancing
compose.kafka-data.yaml              a named volume for the broker's log directory
compose.slow-host.yaml               looser healthcheck budgets
compose.dir-mounts.yaml              directory mounts, for hosts where file mounts fail
compose.dir-mounts-observability.yaml  the same, for the observability overlay

src/kafka/
  README.md                   start here: what each overlay shows and how to run it
  OPERATIONS.md               the runbook: triage, what to capture, what cannot be undone
  MULTI-NODE.md               three brokers on three machines, and its quiet failures
  REPLICATION-LAB.md          RF x minISR measured, and why an ack is not an fsync
  TRANSACTIONS-LAB.md         fencing, abort visibility, the open-transaction LSO
  COMMITS-AND-OFFSETS.md      what a commit stores, and what auto-commit loses
  MULTI-THREADED-CONSUMER.md  three threading models, measured
  STREAM-PROCESSING-LAB.md    Streams and ksqlDB, exercise by exercise
  METRICS-MANUAL.md           the broker metrics that exist, and queries for them
  kafka-admin.sh              topics, lag, offsets, ACLs, quotas, reassignment
  multinode.sh                preflight and status for a cluster across machines
  multinode-certs.sh          the TLS material that cluster needs
  streams-lab/   ksqldb-lab/   consumer-lab/   replication-lab/   transactions-lab/
                              the labs themselves, with their runner scripts

src/checkout/kafka/           admin.go and sasl.go, new files for the demo's producer
test/                         harnesses: ISR, rebalance, pipeline, monitoring,
                              reliability, parameters, consumers, plus demo-doctor.sh
tools/grafana-shared/         one Grafana container shared between projects

integration.patch             every change to a file the demo already has
```

## Two kinds of change, kept apart

Most of this adds to the demo without touching it: the overlays, `src/kafka/`,
the test harnesses. Those are plain files here, and you copy them in.

A smaller part changes files the demo already has — `accounting` and
`fraud-detection` read with `isolation.level=read_committed` and optional SASL,
`checkout` gained a SASL-aware client, and the shared files that wire it
together (`.env`, `Makefile`, the compose files, the broker's Dockerfile).
Those only mean anything on top of a real checkout, so they travel as a patch
instead of as loose files that would overwrite whatever a checkout has.

## Applying it

```sh
git clone https://github.com/open-telemetry/opentelemetry-demo.git
cd opentelemetry-demo

# the standalone pieces. -a keeps the scripts executable, and the trailing
# /. merges into the directories the demo already has
cp -a /path/to/bundle/src/.   ./src/
cp -a /path/to/bundle/test/.  ./test/
cp -a /path/to/bundle/tools/. ./tools/
cp -a /path/to/bundle/compose.*.yaml ./

# the changes to the demo's own files
git apply --check /path/to/bundle/integration.patch   # always this first
git apply /path/to/bundle/integration.patch

cat src/kafka/README.md
```

The patch was cut against upstream commit
[`734e9585`](https://github.com/open-telemetry/opentelemetry-demo/commit/734e958588d593ec5fb0ac68914df25ab3fb93eb)
(2026-07-27). It is a snapshot of one commit, not a tracking branch, so against
a newer checkout `--check` is what tells you whether it still applies. If it
does not, `git checkout 734e9585` gives you a tree it does apply to, and the
labs do not depend on anything newer.

## What is deliberately not here

**The demo itself.** Nothing of upstream's is reproduced beyond the context
lines inside `integration.patch`. Clone it yourself, at a commit you chose.

**The book summaries.** The work this grew out of included detailed
chapter-by-chapter summaries of *Kafka: The Definitive Guide* and *Mastering
Kafka Streams and ksqlDB*. Those are close enough to the books' own text to
stand in for them, so they are not published. Where a lab follows a chapter it
says so, and the book is where the explanation belongs.

**The Korean documents.** These docs were written with Korean as the default and
English alongside. Here English is the default and the Korean versions are left
out. Every English document has a Japanese translation beside it (`.ja.md`);
`src/kafka/README.ja.md` and `STREAM-PROCESSING-LAB.ja.md` come from an earlier
revision and cover part of what their English counterparts now say, the rest
were translated from the current text.

## What was verified

The labs' own documents each carry a note on what was measured and what was
not — most were exercised against a real broker, and the multi-node cluster and
the operations runbook were not, for want of a Docker daemon where they were
written. Those notes are in the documents rather than summarised here, because
the detail is what makes them worth anything.
