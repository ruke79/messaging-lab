<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Reading the Kafka metrics: Prometheus and Grafana

Every query and metric name below was run against a live pipeline and copied
from the result. That matters more than usual here, because the names are
**not** what you would guess: they arrive through OTLP and Prometheus rewrites
them on the way in.

## Where the numbers come from

Nothing scrapes the broker's JMX. The chain is:

```text
kafka  ──(kafkametrics receiver, every 10s)──▶  otel-collector
                                                     │ OTLP/HTTP
                                                     ▼
                                        prometheus /api/v1/otlp
                                                     │
                                                     ▼
                                                  grafana
```

The receiver is configured in `src/otel-collector/otelcol-config-full.yml` with
three scrapers — `brokers`, `topics`, `consumers` — and the collector ships the
result to Prometheus's native OTLP endpoint
(`otelcol-config-observability.yml`). Prometheus is never given a scrape target
for Kafka; metrics are *pushed* to it.

Two consequences worth knowing before you write a query:

* **Resolution is the collector's 10s interval**, not Prometheus's `scrape_interval`.
* **A metric only exists once something produces it.**
  `kafka_consumer_group_lag_ratio` has no series for a group that has never
  committed an offset, and an empty result is a legitimate answer, not a broken
  query.

## The metric names (and the `_ratio` trap)

Listing what actually landed in Prometheus:

```promql
{__name__=~"kafka.*"}
```

```text
kafka_brokers
kafka_consumer_group_lag_ratio
kafka_consumer_group_lag_sum_ratio
kafka_consumer_group_members
kafka_consumer_group_offset_ratio
kafka_consumer_group_offset_sum_ratio
kafka_partition_current_offset_ratio
kafka_partition_oldest_offset_ratio
kafka_partition_replicas
kafka_partition_replicas_in_sync
kafka_topic_partitions
```

**Five of them end in `_ratio`, and they are not ratios.** Prometheus's OTLP
translation appends a unit suffix, and the receiver declares these gauges with
the dimensionless unit `1`, which Prometheus spells `ratio`.
`kafka_consumer_group_lag_ratio` is a lag in records;
`kafka_partition_current_offset_ratio` is an offset. The ones that carry a real
unit — `kafka_brokers`, `kafka_topic_partitions`, `kafka_partition_replicas` —
get no suffix.

Guessing `kafka_consumer_group_lag` returns nothing, silently. When a query
comes back empty, check the name against the list above first.

| metric | labels | what it is |
| --- | --- | --- |
| `kafka_brokers` | *(none)* | brokers the receiver can see |
| `kafka_topic_partitions` | `topic` | partition count |
| `kafka_partition_current_offset_ratio` | `topic`, `partition` | log end offset |
| `kafka_partition_oldest_offset_ratio` | `topic`, `partition` | earliest retained offset |
| `kafka_partition_replicas` | `topic`, `partition` | replicas assigned |
| `kafka_partition_replicas_in_sync` | `topic`, `partition` | replicas in the ISR |
| `kafka_consumer_group_lag_ratio` | `group`, `topic`, `partition` | lag, per partition |
| `kafka_consumer_group_offset_ratio` | `group`, `topic`, `partition` | committed offset |
| `kafka_consumer_group_members` | `group` | members currently in the group |

## Getting to Prometheus

Through the proxy, so it follows `ENVOY_PORT`:

```text
http://localhost:8080/     →  the demo, with Grafana at /grafana and Jaeger at /jaeger
```

Prometheus itself is published directly on `PROMETHEUS_HOST_PORT` (9090 by
default, and movable — see "When a host port is already taken" in
[README.md](README.md)):

```text
http://localhost:9090/query
```

From a shell, without a browser:

```sh
docker exec prometheus wget -qO- \
  'http://localhost:9090/api/v1/query?query=kafka_brokers'
```

## Queries that answer a real question

All measured. The numbers shown are from a run with one broker, a three-partition
`orders` topic and one `accounting` consumer.

### Is anyone falling behind?

```promql
sum by (group) (kafka_consumer_group_lag_ratio)
```

```text
{group="accounting"} = 0        # keeping up
{group="accounting"} = 600      # after the consumer was stopped for 90s
```

Per topic, when a group reads more than one:

```promql
sum by (group, topic) (kafka_consumer_group_lag_ratio)
```

Lag alone does not distinguish "briefly behind" from "falling behind", so pair
it with the direction of travel:

```promql
sum by (group) (deriv(kafka_consumer_group_lag_ratio[5m]))
```

```text
{group="accounting"} = 1.43     # gaining 1.43 records of lag per second
```

Positive and sustained means the consumer is slower than the producer. Zero lag
with a positive derivative is the early warning; a large lag with a negative
derivative is a backlog already draining.

### Is the group actually running?

```promql
kafka_consumer_group_members
```

```text
{group="accounting"} = 1
{group="accounting"} = 0        # nothing is consuming
```

Zero members with growing lag is a dead consumer. Zero members with zero lag is
a group that finished and went away — the same number, opposite meanings, which
is why this is read next to lag rather than alone.

### How fast is the topic being written?

The offset metrics are **gauges**, so use `deriv()`, not `rate()`:

```promql
sum(deriv(kafka_partition_current_offset_ratio[5m]))
```

```text
5.74    # records per second
```

`rate()` on the same data returned `4.38` in the same instant. It is meant for
counters: it treats any decrease as a counter reset and adds the value back, so
a partition whose offsets restart — a recreated topic, retention catching up —
produces a large fictional spike instead of the drop that actually happened.
`deriv()` fits a line to the samples and has no reset logic, which is what a
gauge needs.

Per topic:

```promql
sum by (topic) (deriv(kafka_partition_current_offset_ratio[5m]))
```

### Is replication healthy?

```promql
kafka_partition_replicas - kafka_partition_replicas_in_sync > 0
```

An empty result is the healthy answer, which makes it awkward for a dashboard
panel that should read `0`. Give it a floor:

```promql
count(kafka_partition_replicas - kafka_partition_replicas_in_sync > 0) or vector(0)
```

```text
0
```

This only says something on a replicated cluster. With the single-broker default
every partition has one replica which is always in sync, so it is `0` by
construction — start `make start-kafka-cluster` before expecting it to move.

### How much is the topic holding?

```promql
kafka_partition_current_offset_ratio - kafka_partition_oldest_offset_ratio
```

```text
{topic="orders", partition="0"} = 600
{topic="orders", partition="1"} = 650
{topic="orders", partition="2"} = 300
```

Records still retained per partition. It stops growing when retention starts
deleting, which makes it the way to see retention working — and the spread
between partitions is key skew, counted in records.

For the same story in **bytes**, ask the broker directly. Nothing in the collector
reports partition size, so this one is a CLI answer rather than a query:

```sh
docker exec kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server kafka:9092 \
  --topic-list orders --describe
```

That prints one long JSON line, so pull the sizes out of it:

```sh
docker exec kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server kafka:9092 \
  --topic-list orders --describe \
  | tail -1 | tr '{' '\n' | grep -oE '"partition":"orders-[0-9]+","size":[0-9]+'
```

```text
"partition":"orders-0","size":21847
"partition":"orders-1","size":114
"partition":"orders-2","size":167
```

Measured on a topic deliberately written with one hot key. Records and bytes
agree about *which* partition is hot; they disagree about *how* hot whenever
record sizes vary.

### Is the load spread evenly?

```promql
max(kafka_partition_current_offset_ratio) by (topic)
  / avg(kafka_partition_current_offset_ratio) by (topic)
```

`1` is even; a hot key pushes it toward the partition count. Counting records rather
than bytes, so a topic with uniform record sizes tells the same story as the log-dir
sizes above and one with variable sizes does not — for disk pressure, use the byte
sizes from `kafka-log-dirs.sh`.

## In Grafana

Grafana is at `http://localhost:8080/grafana/` (through the proxy, so it follows
`ENVOY_PORT`). The Prometheus datasource is provisioned already —
`src/grafana/provisioning/datasources/default.yaml` — so it needs no setup.

To build a panel:

1. **Dashboards → New → New dashboard → Add visualization**, then pick the
   **Prometheus** datasource.
2. Switch the query editor from **Builder** to **Code**. The builder's metric dropdown
   is a fine way to confirm a name exists, but these queries are quicker typed.
3. Paste a query from above. For the lag panel, set **Legend** to `{{group}}` so
   the series are named rather than printed as a label set.
4. Panels showing lag or members are **Time series**; "is anything
   under-replicated" is better as a **Stat** with the `or vector(0)` form, so an
   empty result renders as `0` instead of "No data".

Two settings that matter for these particular metrics:

* **Min step**: set it to `10s` or higher. The collector produces a sample every
  ten seconds, and a narrower step interpolates between points that do not
  exist.
* **Range for `deriv()`**: keep the `[5m]` window. Anything under about `[1m]`
  has too few samples at a 10s interval for the regression to be stable, and the
  panel becomes noise.

The demo also ships dashboards under **Dashboards → OpenTelemetry**, which cover
the services rather than the broker. The queries above are the broker-side
complement.

## When a query returns nothing

In order of likelihood:

1. **The name is wrong** — the `_ratio` suffix. Check against the table above.
2. **Nothing has produced that series yet.** A group with no committed offsets
   has no lag series. Consume something first.
3. **The collector is not reaching the broker.** `docker logs otel-collector |
   grep -i kafka` shows the receiver's own errors; `./test/demo-doctor.sh`
   covers the rest of the pipeline.
4. **Prometheus has the metric but not recently.** These are pushed, not
   scraped, so a stopped collector leaves the last value going stale rather than
   a visible gap in a scrape target's `up` metric — there is no
   `up{job="kafka"}` to check.
