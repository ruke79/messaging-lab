# Kafka

This is used as a message queue service to connect the checkout service with
the accounting and fraud detection services.

Kafka is run in KRaft mode. Environment variables are substituted at
deploy-time.

## Getting started

Every section below assumes a running demo. This is how to get there, and how to
tell it worked before moving on.

### Prerequisites

Docker with the Compose plugin, and headroom for what each overlay adds on top of
the demo: the three-broker cluster roughly 2 GB, the Streams lab 500 MB, ksqlDB
1 GB — those are the `deploy.resources.limits.memory` values in the overlays
themselves. All commands are run from the repository root.

Every `docker compose` command in this document needs the demo's full file set.
`kafka`, `checkout`, `accounting` and `fraud-detection` all live in
`compose.full.yaml`, so a bare `docker compose ps kafka` answers *no such
service*, and a bare `docker compose down` leaves the broker running as an
orphan. Set it once per shell, in every shell you use:

```sh
COMPOSE="docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml -f compose.observability.yaml -f compose.extras.yaml"
```

That is exactly what `make start` runs. `compose.extras.yaml` is an empty stub
upstream and is loaded last by convention, so a fork that fills it in should
insert any overlay before it rather than after.

#### Working with an overlay

Sections that use an overlay append the file to each command, as
`$COMPOSE -f compose.kafka-cluster.yaml …`. **Appending it is not optional on
any one command.** Compose recomputes what the project *is* from the file list
you hand it, every time, so to a command that omits the overlay, the overlay's
contents do not exist. There are two symptoms, and the trouble with both is
that neither looks like a failure:

* Containers that only the overlay declares look like someone else's —
  `Found orphan containers (kafka-2, kafka-3)`. That is only a warning, but the
  next command carrying `--remove-orphans` deletes them.
* Settings the overlay layers onto an *existing* service disappear silently.
  `compose.kafka-cluster.yaml` overrides fraud-detection's `KAFKA_ADDR` with
  `kafka:9092,kafka-2:9092,kafka-3:9092`; run
  `up --force-recreate --no-deps fraud-detection` without the overlay and that
  one container comes back on `kafka:9092`, the default from `.env`. A single
  bootstrap broker still discovers the rest, so nothing goes wrong until a
  failover scenario kills `kafka` — and then only that consumer cannot
  reconnect.

If you are staying on one overlay for a session, put it in the variable
instead. For the cluster:

```sh
COMPOSE="docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
  -f compose.kafka-cluster.yaml -f compose.extras.yaml"
```

That is exactly what `make start-kafka-cluster` runs — the default list with
`compose.kafka-cluster.yaml` slotted in ahead of `compose.extras.yaml`. Any
other overlay goes in the same position.

### 1. Build the images this branch changed

Skip this and the demo still starts, but it starts the *upstream* demo. Every
service in `compose.yaml` declares both an `image:` and a `build:`, and
`docker compose up` uses the image whenever one is already present locally. So a
plain `make start` pulls `ghcr.io/open-telemetry/demo:latest-*` and none of the
Kafka work on this branch is in what runs.

Four services carry source changes here:

| Service | What this branch changed |
| --- | --- |
| `kafka` | topic auto-creation off, unclean leader election off, rack awareness, min ISR |
| `checkout` | topic provisioning, idempotent producer, SASL |
| `accounting` | offsets stored after processing, `read_committed`, cooperative sticky, static membership |
| `fraud-detection` | manual commits, rebalance listener, dead letter producer |

```sh
$COMPOSE build kafka checkout accounting fraud-detection
```

Those four carry source changes — and building only those four has now failed
twice, in services this branch never touched, because upstream's `latest`
images drifted past this tree's `compose.yaml`. `frontend-proxy` would not
render its Envoy config, and `load-generator` runs a healthcheck for a process
that is not in the image it pulled. **Build everything instead:**

```sh
$COMPOSE build
```

It takes longer once and removes the whole class of failure. See
[Upstream images drift](#upstream-images-drift) for how to recognise an
instance of it.

The build writes to the same `ghcr.io/open-telemetry/demo:latest-*` tags, so the
next `up` picks it up with no further changes.

**If the demo has already run against the upstream images, discard the volumes
too.** The upstream broker auto-creates topics, so `orders` will exist with one
partition, and this branch's checkout deliberately refuses to expand an existing
topic -- adding partitions changes how keys map to them, which is an operator's
decision, not a service's:

```sh
$COMPOSE down --volumes
```

Two things tell you the build took effect, once the demo is up again:

```sh
./src/kafka/kafka-admin.sh topics
#   orders     PartitionCount: 3   Configs: min.insync.replicas=1,unclean.leader.election.enable=false
#   orders.dlq PartitionCount: 3
```

One partition and no `orders.dlq` means the upstream images are still running.

### 2. Start the demo with Kafka

Kafka belongs to the *full* profile. `make start` already uses it — the
Makefile's default file set is full plus observability plus extras — so the
ordinary start is enough:

```sh
make start
```

Only a bare `docker compose -f compose.yaml up` (the core profile) leaves Kafka
out.

**To start without recreating what is already running**, use `test/demo-up.sh`
instead. `make start` passes `--force-recreate`, which replaces every container
even when nothing changed -- and on this demo that is destructive, because
recreating the broker discards every topic (see
[When a restart empties the broker](#when-a-restart-empties-the-broker)):

```sh
./test/demo-up.sh                              # plain up -d, same file set
./test/demo-up.sh -f compose.kafka-data.yaml   # with an overlay
./test/demo-up.sh checkout                     # one service
```

Compose still recreates a container whose image or configuration actually
changed, so this is safe to use straight after `make build`.

Wait for the broker to report healthy — everything else in this document fails in
confusing ways if you skip this:

```sh
$COMPOSE ps kafka
# STATUS should read: Up (healthy)
```

### When a host port is already taken

Most services publish with no host port at all, so Docker picks a free one and
nothing on the host can clash with them -- grafana, jaeger and opensearch are all
in that group, and are reached through the proxy at <http://localhost:8080/grafana>
and `/jaeger` rather than by their own port.

A collision shows up as a start that dies before any service is healthy, on any
of the `make start*` targets:

```text
Error response from daemon: failed to set up container networking: driver failed
programming external connectivity on endpoint prometheus: failed to bind host
port 127.0.0.1:9090/tcp: address already in use
```

The address in that message is `DOCKER_BIND_IP` from `.env`: it reads
127.0.0.1 because that is the default, and 0.0.0.0 if you set it back.

Stopping the demo does not help, because the port is held by something outside
it. Find the holder first -- `sudo ss -lptn 'sport = :9090'` for a host process,
`docker ps --filter publish=9090` for a container from another project -- then
either free it or move the demo's side.

Three ports are published at fixed numbers, and only these can collide with
something already installed on the machine:

| Variable | Default | Notes |
| --- | --- | --- |
| `ENVOY_PORT` | 8080 | the demo UI. The proxy and Grafana's links follow it |
| `ENVOY_ADMIN_PORT` | 10000 | envoy's admin page, same |
| `PROMETHEUS_HOST_PORT` | 9090 | **the published side only** |

Set the ones you need in `.env.override`, which is loaded after `.env`:

```sh
echo 'PROMETHEUS_HOST_PORT=19090' >> .env.override
./test/demo-up.sh
```

`.env.override` is tracked as an empty file so that `--env-file .env.override`
does not fail on a fresh clone, and it is meant to stay empty in the repository:
it is the per-machine seam. Which ports are free is a property of the host, not
of the project, so committing a value here hands one machine's choice to every
other checkout -- and to anyone reading a doc that still says 9090. Keep the
value local; the reason it was needed belongs in this section instead.

`PROMETHEUS_PORT` is deliberately not the knob for this. It is the port *inside*
the container, and it cannot move: prometheus runs without
`--web.listen-address`, and both the grafana datasource and the collector's OTLP
exporter name `prometheus:9090` directly. Changing it would publish a port
nothing is listening on. The two envoy variables are different -- envoy's own
config is rendered from them, so both sides move together.

### 3. Confirm orders are actually flowing

The demo's load generator places orders on its own. Check that they are reaching
the topic before blaming anything downstream:

```sh
./src/kafka/kafka-admin.sh topics       # orders should exist, 3 partitions
./src/kafka/kafka-admin.sh lag          # both groups present, lag near zero
./src/kafka/kafka-admin.sh peek orders 3
```

`peek` prints the values as bytes, because orders are protobuf — that is
expected, not a corrupted read. If `lag` shows a group missing entirely, its
consumer has not started yet; give it a moment and ask again.

To place one order by hand instead of waiting for the load generator, use the web
UI at <http://localhost:8080> and check out a cart.

### 4. Pick a scenario

Each row is independent. None of them changes the demo when its overlay is not
used, so they can be tried in any order and abandoned at any point.

| I want to see… | Start with | Then read |
| --- | --- | --- |
| the pipeline as shipped | `make start` | [The orders pipeline](#the-orders-pipeline) |
| what a failed record does | `make start`, then the `kafkaQueueProblems` feature flag at <http://localhost:8080/feature/> | [Failed records](#failed-records) |
| a consumer group rebalance | `make start-kafka-scale` | [Scaling a consumer group](#scaling-a-consumer-group) |
| real replication, and a broker dying | `make start-kafka-cluster` | [Running with a replicated Kafka](#running-with-a-replicated-kafka) |
| the labs and tests, without the rest of the demo | `make start-kafka-brokers` | [Just the brokers](#just-the-brokers) |
| proof that no acknowledged record is lost | `make start-kafka-cluster` then `make run-kafka-reliability-test` | [Validating reliability](#validating-reliability) |
| authentication and ACLs | the `compose.kafka-secure.yaml` overlay | [Authentication and authorization](#authentication-and-authorization) |
| cross-cluster mirroring | the `compose.kafka-mirror.yaml` overlay | [Mirroring to a second cluster](#mirroring-to-a-second-cluster) |
| stream processing (Streams, ksqlDB) | the `compose.kafka-streams.yaml` overlay | [STREAM-PROCESSING-LAB.md](STREAM-PROCESSING-LAB.md) |
| what multi-threaded consumption costs and buys | the `compose.kafka-consumer.yaml` overlay | [MULTI-THREADED-CONSUMER.md](MULTI-THREADED-CONSUMER.md) |

The two overlays that are not wrapped in a `make` target are started like this:

```sh
# authenticated broker + per-service principals
$COMPOSE -f compose.kafka-secure.yaml up -d
./src/kafka/kafka-admin.sh acls-grant
./src/kafka/kafka-admin.sh acls

# a standby cluster with MirrorMaker 2 copying into it
$COMPOSE -f compose.kafka-mirror.yaml up -d
./src/kafka/kafka-mirror.sh status
./src/kafka/kafka-mirror.sh verify
```

### 5. Stop, and start over cleanly

```sh
make stop                                # stops everything, discards volumes
$COMPOSE down --remove-orphans           # stops everything, keeps volumes
```

What `--volumes` does and does not do here is worth being exact about, because
the obvious reading is wrong. The broker's topics, committed offsets and KRaft
metadata log are **not** in a volume: `log.dirs` is Kafka's default
`/tmp/kafka-logs`, inside the container. A plain `down` destroys them already.
The three mounts an inspect shows on the broker are anonymous volumes the
apache/kafka image declares -- `/etc/kafka/secrets`, `/mnt/shared/config`,
`/var/lib/kafka/data` -- and the broker writes to none of them.

Across the whole file set, compose declares exactly one named volume,
`streams-lab-state`. Everything durable-looking elsewhere -- opensearch indices,
astronomy-db, grafana, prometheus -- sits in an anonymous volume that the images
create and nothing tracks.

So `--volumes` on a teardown buys two things, and neither is about the broker:

* Anonymous volumes are freed instead of being left dangling. Without it every
  `up` makes a new set and every `down` orphans the old one. Check what has
  accumulated with `docker volume ls -qf dangling=true | wc -l`.
* `streams-lab-state` is discarded, so the Streams lab's RocksDB state stores
  start empty.

Keep the volumes when the lab state is worth more than the disk. Topics go
either way, so re-run `streams-lab.sh topics` and `seed` afterwards.

One thing `--volumes` is not: a way to fix a broker that will not start. That is
a diagnosis, and the answer to it is never "delete the data" -- see
[When the cluster cannot form a quorum](#when-the-cluster-cannot-form-a-quorum).
The demo can be careless here only because it has no durable broker storage to
lose; `compose.kafka-data.yaml` is how you opt out of that.

### When something does not work

Start here rather than guessing. `test/demo-doctor.sh` checks the demo against
the ways it usually breaks -- containers stuck in `Created` after an aborted
start, containers left on a network that no longer exists, upstream images
running instead of the ones this branch builds, and a broker whose topics were
wiped by a recreate -- and prints the recovery command for whatever it finds:

```sh
./test/demo-doctor.sh            # exits non-zero if anything failed
./test/demo-doctor.sh --quick    # skip the checks that take ~10s
```

| Symptom | Cause |
| --- | --- |
| `UNKNOWN_TOPIC_OR_PARTITION` from a consumer | `checkout` has not created the topic yet; it is created at checkout's startup, not the broker's |
| a script says a container is not running | that scenario's overlay is not up — the scripts name the compose file they need |
| `lag` shows a group with no members | the consumer is still starting, or it crashed; `$COMPOSE logs accounting` |
| the reliability test skips its scenario | it needs three brokers: `make start-kafka-brokers` first, or `start-kafka-cluster` for the whole demo |
| `make start-kafka-cluster` dies pulling images | it pulls two dozen of them. `make start-kafka-brokers` pulls one, and is enough for every lab and test that talks to Kafka directly |
| `frontend-proxy` exits with `SocketAddressValidationError.Address: value length must be at least 1 characters` | a `*_HOST` the Envoy template needs arrived empty. `DEMO_VERSION=latest` pulls *upstream's* rolling image, whose template has moved on from this checkout's `compose.yaml` — measured once as `LOCUST_WEB_HOST`, a cluster upstream added and this file set does not pass. Build it from this tree instead: `make build service=frontend-proxy`. See [Upstream images drift](#upstream-images-drift) |
| `orders` stays empty and every Kafka exercise reports no traffic | `load-generator` is `unhealthy` with `pgrep: not found`. The same drift: this tree drives k6 and checks `pgrep k6`, upstream's `latest` image is still Locust. Nothing crashes, so it is quiet — `make build service=load-generator`. See [Upstream images drift](#upstream-images-drift) |
| topic creation fails with `InvalidReplicationFactor` | a single-broker demo cannot satisfy `replication.factor=3`; use the cluster overlay |
| `munger failed … could not unmount bind mount` on start | a Rancher Desktop on WSL bind-mount fault, not a demo one. Restart Rancher Desktop (`wsl --shutdown`), or start without recreating every container: `make start DOCKER_COMPOSE_UP_FLAGS="--remove-orphans --detach"` |
| `dependency failed to start: container X is unhealthy`, and most containers sit in `Created` | the host is slower than the demo's ~110 second healthcheck budget. See [When the host is slow to start containers](#when-the-host-is-slow-to-start-containers) |
| `error mounting … to rootfs at "/some/file": not a directory` | the host cannot bind-mount a single file. See [When the host cannot bind-mount a file](#when-the-host-cannot-bind-mount-a-file) |
| every topic vanished after an `up`, and `orders` is gone | the broker keeps its log directory inside the container, so recreating it wipes the cluster. See [When a restart empties the broker](#when-a-restart-empties-the-broker) |
| a broker restarts endlessly, `OOMKilled` false, `exit=143` | the container memory limit, not the host. `dmesg` names it; see [When the broker restarts forever and `OOMKilled` says false](#when-the-broker-restarts-forever-and-oomkilled-says-false) |
| all three brokers restart in a loop, logging `Election timed out` | the quorum never formed. Do **not** reach for `--volumes`; see [When the cluster cannot form a quorum](#when-the-cluster-cannot-form-a-quorum) |

### When the host is slow to start containers

Most services are gated behind `depends_on: condition: service_healthy`, and the
demo allows each of them roughly 110 seconds from start to healthy. On a host
where a container takes minutes rather than seconds -- Rancher Desktop under WSL
is the case this was written for -- one service missing that budget aborts the
whole `up`, and every container behind it is left in `Created`. The symptom is a
final line reading `dependency failed to start: container <name> is unhealthy`.

`compose.slow-host.yaml` widens the budget to five minutes for every service that
has a healthcheck. It overrides only the timings, so each service keeps its own
`test` command. Load it before `compose.extras.yaml`:

```sh
make start DOCKER_COMPOSE_FILES_EXTRAS="-f compose.slow-host.yaml -f compose.extras.yaml"
```

That works with any of the start targets, `start-kafka-cluster` included. The
raw form is:

```sh
docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
  -f compose.slow-host.yaml -f compose.extras.yaml up -d
```

It is a workaround for a slow machine, not a setting to copy into a deployment:
it relaxes liveness along with startup, so a genuinely hung service goes
unnoticed for five minutes instead of one. A real deployment separates the two --
in Kubernetes, a generous `startupProbe` alongside a strict `livenessProbe` --
and sets both from measured startup times rather than from a round number.

### When a build fails before it starts

`make build` can fail without ever reaching a Dockerfile:

```text
 => ERROR [internal] booting buildkit
 => => starting container buildx_buildkit_<some>-builder0
Error response from daemon: failed to discover GPU vendor from CDI: no known GPU vendor found
```

Nothing in this repository is involved. `docker compose build` uses whichever
buildx builder is currently selected, and that selection is **global to your
Docker install**, not per project -- a builder created for some other piece of
work is still the default here. Builders on the `docker-container` driver run
BuildKit inside a container they have to start first, so anything that stops
that container from starting stops every build on the machine.

Check which builder is selected, and what driver it uses:

```sh
docker buildx ls
```

The `default` builder uses the `docker` driver: BuildKit inside the daemon, with
no container to boot, which is all this demo needs. Switch to it:

```sh
docker buildx use default
make build service="checkout shipping"
```

To leave the other builder selected and only bypass it for one command:

```sh
BUILDX_BUILDER=default make build service="checkout shipping"
```

Multi-platform builds (`make build-multiplatform`) *do* need a container-driver
builder, so if that is why the other builder exists, fix its boot failure rather
than deleting it -- and use `default` for ordinary single-platform builds in the
meantime.

### When the host cannot bind-mount a file

Some hosts mount a directory correctly but fail on an individual file. Under
Rancher Desktop on WSL the repository lives in one distro and the daemon runs in
another, and when that share goes stale the daemon cannot find the source path,
substitutes an empty directory, and the container dies at create time:

```text
error mounting "/mnt/wsl/rancher-desktop/run/docker-mounts/<uuid>" to rootfs
at "/docker-entrypoint-initdb.d/init.sql": not a directory
```

Because nearly everything is gated behind `depends_on`, one such failure aborts
the `up` and leaves the rest of the demo in `Created`. Six services mount a
single file: `otel-collector` and `product-catalog` and `astronomy-db` in the core
and full layers, and `jaeger` and `grafana` and `prometheus` in the observability
layer.

Fix the host first if you can -- re-enable the WSL integration for the distro
(Rancher Desktop, Preferences, WSL, Integrations), or restart Rancher Desktop with
the distro already running. This one-liner says whether it worked, and is worth
running before an `up` rather than after 30 containers have been created:

```sh
docker run --rm -v "$(pwd)/otel-config.yml:/test.yml:ro" busybox head -3 /test.yml
```

When fixing the host is not an option, `compose.dir-mounts.yaml` replaces each of
those file mounts with a mount of the directory holding the file, and repoints the
service at it:

```sh
docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml \
  -f compose.dir-mounts.yaml -f compose.extras.yaml up -d
```

The observability layer's three mounts (jaeger, grafana, prometheus) are in a
second file, because the collector's command differs between the two profiles and
one file cannot be right for both. With observability up, load both:

```sh
docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
  -f compose.dir-mounts.yaml -f compose.dir-mounts-observability.yaml \
  -f compose.extras.yaml up -d
```

Nothing about what the services read changes. `astronomy-db` still runs the same
`init.sql`, because postgres runs every `*.sql` in the directory it is given and
`src/postgresql` holds only that one file. `product-catalog` still reads the same
`otel-config.yml`, named by `OTEL_CONFIG_FILE`. `otel-collector` still loads the
same configs; its `command` moves with them, which is why the overlay has to know
which layers are in play.

Dropping observability costs the Jaeger and Grafana and Prometheus UIs and nothing
else -- every Kafka scenario in this document works without them.

### When a restart empties the broker

The demo's broker keeps its log directory inside the container rather than on a
volume, so anything that recreates that container destroys every topic and every
record. `docker compose up --force-recreate` does it, and so does a
`--force-recreate` aimed at a *different* service, because compose recreates
dependencies along with the service you named.

What makes it confusing is what happens next. `checkout` provisions `orders` and
`orders.dlq` at its own startup, so a broker wiped underneath a running checkout
stays empty: the producer has no topic, `auto.create.topics.enable` is off, and
the whole pipeline goes quiet without anything logging an obvious cause.

Two ways out.

Recover by restarting the service that owns the provisioning:

```sh
$COMPOSE up -d --force-recreate --no-deps checkout
./src/kafka/kafka-admin.sh topics
```

Or stop it happening at all, with `compose.kafka-data.yaml`, which gives the broker
a named volume for its log directory:

```sh
docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml \
  -f compose.kafka-data.yaml -f compose.extras.yaml up -d
```

**Build the broker image before using the overlay.** Docker seeds an empty named
volume from the image, so an image without `/tmp/kafka-logs` in it leaves the
volume root-owned while the broker runs as `appuser`, and the broker crash-loops
on `AccessDeniedException` writing `meta.properties`. This branch's Dockerfile
creates the directory so the volume inherits that ownership:

```sh
$COMPOSE build kafka
```

This is why the overlay is opt-in rather than folded into
`compose.extras.yaml`: loading it everywhere would apply it on machines that
have not built the image, where the demo would then not start at all. If a
volume was already created wrong, the image alone does not fix it -- discard it
with `down --volumes` and start again.

`down --volumes` still discards the data, which is what a scenario that should
start from nothing wants. The overlay covers the single broker of
`compose.full.yaml`; the three-broker cluster overlay defines its own brokers and
would need its own volumes.

### When the broker restarts forever and `OOMKilled` says false

The symptom is a single broker with a restart count in the hundreds or
thousands, a clean shutdown in its log -- reapers stopping in order, the quorum
controller closing its event queue -- and an inspect that denies memory had
anything to do with it:

```text
oom=false exit=143 restarts=1578
```

Both of those readings mislead. `exit=143` is 128+15, so SIGTERM, which looks
like something asked the broker to stop. And `OOMKilled` is set only when the
process the kernel picked was PID 1; the kernel is free to pick any process in
the cgroup, and this container has more than one JVM in it.

The kernel log is the record that is not ambiguous:

```sh
sudo dmesg -T | grep -iE 'oom-kill|killed process|memory cgroup' | tail -20
```

What it says on an affected host:

```text
oom-kill:constraint=CONSTRAINT_MEMCG,... task=java,pid=1453233
Memory cgroup out of memory: Killed process 1453233 (java) anon-rss:369448kB
```

`CONSTRAINT_MEMCG` is the whole diagnosis: this is **the container's own limit**,
not the host running out. Confirm by looking at the host at the same time --
`free -h` showing 91 GiB free next to that line is the point. Raising Docker's
memory allocation does nothing here; the number that matters is the service's
`deploy.resources.limits.memory`.

Two things caused it in this tree, and both are fixed in the compose files now:

* **620M could not hold the broker.** Upstream's figure does not account for
  this fork's image adding the OTel Java agent, so a 400M heap plus metaspace,
  code cache, thread stacks and the agent sat at the ceiling. All three broker
  services now ask for 1024M.
* **The healthcheck put a second JVM in the same cgroup.** The probe runs
  `kafka-topics.sh`, every bin/ script inherits `KAFKA_OPTS`, and the image sets
  it to load the agent -- so each probe started an agent-instrumented JVM beside
  the broker, every 3 seconds during the 90s start period. The probe now clears
  `KAFKA_OPTS`, which also makes it several seconds faster.

This is not only the broker. Any service whose memory grows with how much
telemetry the demo produces can hit the same wall, and the three-broker cluster
plus the labs produce a good deal more than the single-broker demo upstream
sized these numbers for. `prometheus` is the one that shows up next: the
kafkametrics receiver emits series per topic and per partition, and upstream's
200M does not cover the cluster's topics.

Two signals to read together:

| | |
| --- | --- |
| `exit=137` | SIGKILL, the OOM killer's own signal |
| `exit=143` | SIGTERM -- a graceful shutdown, so look for who asked |

A restart loop also churns container IP addresses, since a restarting container
gets a new one from the bridge pool. That is a symptom, not a cause: nothing in
this tree pins an IP -- every reference is a compose service name resolved by
Docker's DNS -- so chase the exit code rather than the addresses.

Sizing by heap alone will not find these. A JVM service can be checked by
comparing `-Xmx` against the limit; everything else has no heap setting to
compare, and its footprint is a function of the workload. Those are the ones to
watch with `docker stats` against the limit while the demo is under load, and in
this tree they are:

| Service | Runtime | What grows it |
| --- | --- | --- |
| `prometheus` | Go | active series -- one per topic and per partition from the kafkametrics receiver |
| `otel-collector` | Go | spans and metrics in flight |
| `load-generator` | k6 + headless Chromium | `LOAD_GENERATOR_VUS`, and `K6_BROWSER_ENABLED` above all -- measured at 505 MiB with the browser running |
| `checkout`, `product-catalog` | Go | request rate; both also carry a `grpc_health_probe` in the same cgroup |
| `cart` | .NET | request rate |

One caveat on measuring, because it cost a wrong conclusion here. **A reading
taken while a container sits near its limit understates what it wants.** These
two were measured at 16.8 and 18.2 MiB in 20M; raised to 64M and left under the
same load, the same services settle at 20.9 and 34.4 MiB. Part of that is a
process caught shortly after an OOM restart with a young heap, and part is a
runtime that collects less often when it has room. Either way, do not size to a
reading taken under pressure -- give it room first, let it run, then measure.

`product-catalog` also showed what that pressure costs when it does not crash,
and the shape is worth recognising. For the same work:

| | 20M limit, 91% used | 64M limit, 54% used |
| --- | --- | --- |
| CPU | 92.9% | 12.1% |
| block I/O read | 1.17 TB | 21 MB |

A cgroup too small to hold the working set makes the kernel reclaim file pages
that the process then reads again. The cost appears as reclaim CPU and as an
absurd amount of re-reading, and neither is a crash -- the service stays up and
looks merely busy. **Read `docker stats`' BLOCK I/O column next to MEM %**: a
terabyte of reads on a service that touches a few files is not a workload, it is
a limit too small for one.

Every one of those numbers came from upstream's single-broker demo. The
three-broker cluster and the labs give them more to do, and four of them --
the broker, `prometheus`, `checkout` and `load-generator` -- have needed raising
because of it.

A last trap in the probe itself. A readiness probe is a **separate process in
the same cgroup**, so it counts against the same limit. The broker's forked a
JVM every three seconds; `checkout`'s `grpc_health_probe` is small but was still
the allocation that tipped a 20M cgroup over, and the kernel log names it as the
caller rather than naming the service.

If you hit it on an older checkout, break the loop first so the post-mortem
state holds still, then pull:

```sh
docker update --restart=no kafka
```

To raise a limit without editing the compose files -- for a one-off, or to find
the floor on your own host -- override it on the running container. It does not
survive a recreate, which is the right property for an experiment:

```sh
docker update --memory 1500m --memory-swap 1500m kafka
```

### When the cluster cannot form a quorum

All three brokers restart in a loop, and the log repeats only this:

```text
[RaftManager id=1] Connection to node 2 (kafka-2/…:9093) could not be established.
[RaftManager id=1] Election timed out before receiving sufficient vote responses
    ... voterStates={1=GRANTED, 2=UNRECORDED, 3=UNRECORDED}
```

Read the `epoch` first. It rises by one per failed election, so a value in the
thousands means this is not a startup that is still settling but a state that
has been stuck for hours. `restart: unless-stopped` restarts the same container
rather than recreating it, so the metadata log survives and the count carries on
climbing.

**Deleting volumes is not the remedy.** In production that is throwing the
cluster away, and here it does not even apply: the demo broker's metadata log
lives inside the container, at Kafka's default `/tmp/kafka-logs`, not in a named
volume. The three mounts in `docker inspect kafka --format '{{json .Mounts}}'`
are anonymous volumes the apache/kafka image declares — `/etc/kafka/secrets`,
`/mnt/shared/config`, `/var/lib/kafka/data` — and the broker writes to none of
them. `--volumes` therefore destroys other services' data and leaves the brokers
exactly as they were.

Least destructive first:

| | Command | What it costs |
| --- | --- | --- |
| 1. enough if it was a startup race | `docker restart kafka kafka-2 kafka-3` | nothing |
| 2. check the three agree with each other | below | nothing |
| 3. recreate the containers | `$COMPOSE … down` (**without** `--volumes`), then `up` | every topic and record |

For step 2, what matters is whether all three are looking at the same quorum:

```sh
for c in kafka kafka-2 kafka-3; do
  echo "== $c"
  docker inspect $c --format '{{range .Config.Env}}{{println .}}{{end}}' \
    | grep -E 'QUORUM_VOTERS|NODE_ID|LISTENERS'
done
```

If `KAFKA_CONTROLLER_QUORUM_VOTERS` differs between them — in particular if one
of them reads `1@kafka:9093` alone — then an `up` that omitted the cluster
overlay recreated that one container with the single-broker configuration. See
[Working with an overlay](#working-with-an-overlay).

Step 3 works only because this is a demo: destroying the container destroys the
metadata log with it, so the next start formats fresh. The operational
equivalent is rebuilding one node from its surviving peers, not emptying all
three at once.

## The orders pipeline

`checkout` produces one protobuf encoded `OrderResult` per placed order to the
`orders` topic. Two independent consumer groups read it:

| Component | Role | Group |
| --- | --- | --- |
| `checkout` | producer | — |
| `accounting` | consumer, writes orders to Postgres | `accounting` |
| `fraud-detection` | consumer, counts orders | `fraud-detection` |

Each consumer is its own group, so both receive every order.

## Topic provisioning

The broker runs with `auto.create.topics.enable=false`. `checkout` creates the
topic on startup with an admin client: it describes the topic, and creates it
only when the broker reports `UNKNOWN_TOPIC_OR_PARTITION`. If the topic already
exists with fewer partitions than configured, checkout logs a warning rather
than expanding it, because adding partitions changes how keys map to partitions
for records already on the topic.

Topic creation failures are logged and do not stop checkout from starting; the
consumers retry metadata until the topic appears.

| Variable | Default | Effect |
| --- | --- | --- |
| `KAFKA_TOPIC` | `orders` | Topic name |
| `KAFKA_TOPIC_PARTITIONS` | `3` | Partition count at creation |
| `KAFKA_TOPIC_REPLICATION_FACTOR` | `1` | Replicas per partition |
| `KAFKA_TOPIC_MIN_INSYNC_REPLICAS` | `1` | Replicas that must ack a write |

## Producer settings

`checkout` runs an idempotent producer:

* `acks=all` — a write is acknowledged only once every in-sync replica has it.
* `enable.idempotence=true` — records carry sequence numbers, so a retry after a
  lost acknowledgment is deduplicated by the broker instead of appended twice.
  Sarama requires `acks=all`, `retries >= 1` and one in-flight request per
  connection for this, which the producer sets.
* Retries are bounded with a backoff rather than disabled, so a leader election
  does not surface as a failed order.
* Records are keyed by order ID, so every event for an order lands on the same
  partition and is consumed in order.
* `compression.type=snappy`.
* `client.id=checkout`, so broker-side logs, metrics and quotas attribute
  traffic to the service.

These are the defaults, not constants: `KAFKA_PRODUCER_ACKS`,
`KAFKA_PRODUCER_IDEMPOTENCE`, `KAFKA_PRODUCER_LINGER` and
`KAFKA_PRODUCER_BATCH_BYTES` override them per run, so the trade-offs can be
reproduced without editing code — procedures in
[`test/kafka-parameter-tests.sh`](../../test/kafka-parameter-tests.sh).

## Consumer settings

Both consumers share the same reliability posture:

* `auto.offset.reset=earliest` — a freshly joined group processes orders
  produced before it finished joining instead of silently skipping them.
* **Offsets advance only after an order has been processed.** `accounting`
  disables `enable.auto.offset.store` and stores the offset after the order is
  written to Postgres; `fraud-detection` disables `enable.auto.commit` and
  commits after each batch, plus a synchronous commit on partition revocation
  and on shutdown. Without this a crash between the poll and the write skips
  those orders permanently.
* `partition.assignment.strategy=cooperative-sticky` — a rebalance moves only
  the partitions that need to move, instead of pausing the whole group.
* `group.instance.id` — set `KAFKA_GROUP_INSTANCE_ID` to make a consumer a
  static member, so a restart rejoins with the same identity and keeps its
  partitions instead of triggering a rebalance. It is off by default: these
  consumers hold no local state worth preserving, and a static member does not
  leave the group on shutdown — not even on a clean one — so its partitions go
  unconsumed until `session.timeout.ms` expires. Both halves of that bargain
  are measured: `run-rebalance-test.sh --scenario static` shows the restart
  costing no rebalance at all, and `--scenario static-gap` shows a polite
  `docker stop` costing 9.2s at a six-second session and 24.7s at a twenty-
  second one, against 2.8s for a dynamic member. Each replica needs its own
  value; two members sharing an instance ID fence each other.
* `client.rack` (`KAFKA_CLIENT_RACK`) — lets a consumer fetch from a replica in
  its own rack. Only has an effect with more than one replica.
* `fraud-detection` caps `max.poll.records` at 50. The `kafkaQueueProblems`
  feature flag makes it sleep one second per record, and a default 500 record
  batch would take longer than `max.poll.interval.ms`, which evicts the consumer
  from its group and leaves it rebalancing instead of consuming.

`fraud-detection` also installs a shutdown hook that calls `wakeup()`, commits
synchronously and closes the consumer, so a stop commits what it processed and
leaves the group immediately rather than waiting for the session to time out.
Enabling static membership trades that prompt departure away by design.

These too are defaults rather than constants: `KAFKA_AUTO_OFFSET_RESET`,
`KAFKA_ISOLATION_LEVEL`, `KAFKA_ASSIGNMENT_STRATEGY`,
`KAFKA_MAX_POLL_INTERVAL_MS` / `KAFKA_SESSION_TIMEOUT_MS` /
`KAFKA_HEARTBEAT_INTERVAL_MS`, and (fraud-detection only)
`KAFKA_MAX_POLL_RECORDS` override them per run — procedures in
[`test/kafka-parameter-tests.sh`](../../test/kafka-parameter-tests.sh).

## Broker settings

Set in `src/kafka/Dockerfile`, overridable per deployment:

| Variable | Default | Effect |
| --- | --- | --- |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Topics are created explicitly |
| `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE` | `false` | An out-of-sync replica is never elected leader, so committed records are not lost |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `1` | Replication for auto-created internal topics |
| `KAFKA_MIN_INSYNC_REPLICAS` | `1` | Broker-wide floor for `acks=all` |
| `KAFKA_BROKER_RACK` | `zone-a` | Rack this broker is in |
| `KAFKA_REPLICA_SELECTOR_CLASS` | `RackAwareReplicaSelector` | Honours `client.rack` on fetches |

## Failed records

A consumer that hits a problem has to decide whether retrying can help, because
committing the offset of a record it did not process loses that record.

**Failures that recovery can fix are retried.** When accounting cannot reach
Postgres it seeks back to the record and waits instead of advancing the offset,
so the order is still there when the database returns. Nothing is acknowledged
until it is persisted.

**Failures that retrying cannot fix are moved aside.** A record that is not a
valid `OrderResult` will never parse, so both consumers publish it to
`KAFKA_TOPIC_DLQ` (`orders.dlq` by default) and move on, rather than dropping it
or blocking the partition behind it. Each group dead-letters independently, so a
record that neither can read appears once per group. The copy keeps the original
key, value and headers, plus:

| Header | Meaning |
| --- | --- |
| `demo.dlq.origin` | `topic-partition@offset` the record came from |
| `demo.dlq.consumer` | the group that gave up on it |

The original `traceparent` is preserved too, so a dead-lettered record still
points back at the trace that produced it.

```sh
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic orders.dlq --from-beginning \
  --property print.headers=true
```

Checkout provisions the dead letter topic alongside `orders`, with the same
partition count and durability settings.

Both halves of that decision are measured rather than described.
`test/kafka-pipeline/run-pipeline-test.sh` produces into the demo's own `orders`
topic and watches what the demo's own consumers do with it:

```sh
make run-kafka-pipeline-test                        # poison, headers, offsets, valid, retry
./test/kafka-pipeline/run-pipeline-test.sh --list   # what each scenario asserts
```

An unparseable record must appear in `orders.dlq` exactly once per consumer group,
keep its key, value and `traceparent`, and carry a `demo.dlq.origin` that resolves
back to the record it names; every group must then commit past it. A well-formed
order must reach nobody's DLQ. And with `astronomy-db` stopped, accounting must
retry the order every five seconds and hold its offset -- with nothing in the DLQ
-- then catch up on its own when the database returns, while fraud-detection,
which has no database, is never behind. It discovers which groups are consuming
rather than assuming both, restarts the database even when interrupted, and skips
the retry scenario when accounting or the database is not running.

The retry scenario found the bug it now guards. EF Core wraps a transient Npgsql
failure two exceptions deep, and `IsTransient` in `src/accounting/Consumer.cs`
looked one level down, so a stopped database sent a perfectly good order to
`orders.dlq` -- and the log said only `moving it to orders.dlq`. It now walks the
whole chain.

## Scaling a consumer group

Each consumer runs as a single replica by default, so one member of each group
owns all three partitions. To split the work, start the demo with the scaled
consumer layer:

```sh
make start-kafka-scale
```

or

```sh
$COMPOSE -f compose.kafka-scale.yaml up
```

`KAFKA_CONSUMER_REPLICAS` controls how many replicas each group gets. Replicas
beyond `KAFKA_TOPIC_PARTITIONS` sit idle, because a partition only ever has one
owner within a group. The replicas have no fixed container name, so read their
logs through compose:

```sh
$COMPOSE -f compose.kafka-scale.yaml logs -f fraud-detection
```

Stopping one replica shows cooperative rebalancing: only the partitions the
departing member owned are reassigned, and the replicas that keep their
partitions carry on consuming.

To measure what each way of losing or gaining a consumer costs, rather than
watching for it, there is a harness:

```sh
make run-kafka-rebalance-test                            # all scenarios
./test/kafka-rebalance/run-rebalance-test.sh --list      # what each one asserts
```

It times a polite leave against a crash, shows that the crash delay follows
`session.timeout.ms` rather than being fixed, proves a consumer past the
partition count is assigned nothing, and contrasts dynamic against static
membership: a restarted dynamic member rejoins as a *third* member and forces a
rebalance, while a static one takes its own place and the group never leaves
`Stable`. It runs plain console consumers on its own topic and groups, so it
needs neither the scaled overlay nor a rebuild, and leaves the demo's data and
groups untouched.

Compose names the replicas `<project>-<service>-<n>`, and `<project>` defaults to
the name of the directory you cloned into — `kafka-fraud-detection-2` in a clone
named `kafka/`, `opentelemetry-demo-fraud-detection-2` under the upstream name.
Rather than guess it, list them and keep one:

```sh
$COMPOSE -f compose.kafka-scale.yaml ps fraud-detection

VICTIM=$($COMPOSE -f compose.kafka-scale.yaml ps --format '{{.Name}}' fraud-detection | sort | sed -n 2p)
echo "$VICTIM"
docker stop "$VICTIM"
```

How the replica goes away decides what you are actually watching:

| Command | Signal | What the group sees |
| --- | --- | --- |
| `docker stop <name>` | SIGTERM | the consumer closes cleanly and sends LeaveGroup, so the rebalance starts immediately |
| `docker kill <name>` | SIGKILL | nothing is sent; the group waits out `session.timeout.ms` before reassigning. This is the honest simulation of a crashed host |

Bring it back with `docker start <name>`, or drop a replica through compose
instead, which is closer to a deliberate scale-in:

```sh
$COMPOSE -f compose.kafka-scale.yaml up -d --scale fraud-detection=2
```

Do not set `KAFKA_GROUP_INSTANCE_ID` when scaling, since every replica would
claim the same static identity and fence each other out of the group.

## Operating the topics

`src/kafka/kafka-admin.sh` wraps the administrative operations the book reaches
for when inspecting or repairing a cluster. It runs against whichever brokers
the demo currently has up.

```sh
./src/kafka/kafka-admin.sh topics                    # partitions, replicas and non-default config
./src/kafka/kafka-admin.sh topics <topic>...         # the same for any other topic
./src/kafka/kafka-admin.sh unhealthy                 # under replicated, at min ISR, or no leader
./src/kafka/kafka-admin.sh groups                    # every group, its state and its members
./src/kafka/kafka-admin.sh lag                       # committed offset, log end offset and lag
./src/kafka/kafka-admin.sh reset fraud-detection earliest
./src/kafka/kafka-admin.sh reset fraud-detection 2026-01-01T00:00:00.000
./src/kafka/kafka-admin.sh offsets-save accounting /tmp/before.csv
./src/kafka/kafka-admin.sh offsets-load accounting /tmp/before.csv
./src/kafka/kafka-admin.sh config-set orders retention.ms=3600000
./src/kafka/kafka-admin.sh config-unset orders retention.ms
./src/kafka/kafka-admin.sh partitions 6
./src/kafka/kafka-admin.sh purge orders.dlq
./src/kafka/kafka-admin.sh leaders
./src/kafka/kafka-admin.sh reassign orders 1,2,3
./src/kafka/kafka-admin.sh peek orders 5
./src/kafka/kafka-admin.sh quota checkout 1024
```

A few of them are worth explaining rather than just listing:

* `offsets-save` is `--reset-offsets --to-current --dry-run --export`: it changes
  nothing and writes the CSV that `offsets-load` puts back. Taking one before
  moving a group is the difference between a replay and an accident.

  **Stop the group's consumers first, then save.** `--dry-run` means "do not
  apply", not "do not check": the tool refuses an active group either way.
  Worse, it writes that refusal to *stdout* and exits 0, so an unguarded save
  produces a file containing an error message and calls it success -- and you
  only find out when the rollback you are relying on fails to parse.
  `offsets-save` therefore validates its own output and fails rather than
  leaving that file behind. The order that works is: stop consumers, save,
  reset, start consumers.
* `config-set` uses `kafka-configs.sh` rather than `kafka-topics.sh --alter`,
  which the book calls the fragile way to change configuration. The `--describe`
  output that follows lists each value's *synonyms*, which is how to tell an
  override apart from an inherited default.
* `reassign` is three steps — propose, execute, verify — and prints the current
  assignment first, because that is also the rollback plan. It always sets
  `--throttle` (`KAFKA_REASSIGN_THROTTLE`, 10 MB/s by default): moving replicas
  competes with live traffic for network and page cache. Note that `--generate`
  preserves the replication factor, so the broker list has to be at least as long
  as the factor; reassignment moves replicas and never removes them.
* `unhealthy` asks the three questions worth asking first. `--at-min-isr-partitions`
  is the interesting one: those partitions are still accepting writes, and one more
  failure stops them.
* `peek` reads without joining a consumer group, so it cannot move anybody's
  committed offsets. Orders are protobuf, so the value prints as bytes.

Two of these change data rather than report on it:

* `reset` moves a group's committed offsets, which is how you replay a period
  of orders without building replay into the service. Kafka rejects it while the
  group has live members, because they would immediately overwrite the new
  offsets, so stop the consumers first.
* `partitions` cannot be undone and only affects records written afterwards.
  Orders already on the topic stay on the partition their key hashed to at the
  time, so a key can end up split across two partitions.

`quota` throttles a client to a byte rate, which the broker enforces by delaying
its responses; `produce-throttle-time-avg` on the client shows it happening.
Combined with the `kafkaQueueProblems` feature flag it is a way to watch
backpressure reach the producer.

## Validating reliability

Chapter 7 of Kafka: The Definitive Guide recommends proving the configuration
rather than trusting it. `test/kafka-reliability/run-reliability-test.sh` does
that with the `VerifiableProducer` and `VerifiableConsumer` that ship with
Kafka: it creates its own topic, produces with `acks=all` through a broker
failure, and checks that every acknowledged record can be read back.

```sh
make start-kafka-cluster
make run-kafka-reliability-test
```

The default scenario stops the leader of a partition mid-produce and restarts
it, so it needs the three brokers of the replicated layer. `--scenario none`
establishes the baseline and works against the single broker demo too.

## Exactly-once, and where it stops applying

Chapter 8 separates two things the demo needs to keep apart. The **idempotent
producer** removes duplicates caused by the producer's own retries, and checkout
has used it since the producer settings above; it costs one extra API call at
startup and 96 bits per record batch. **Transactions** are a different feature:
they make an atomic multipartition write and fence zombie producers, which gives
exactly-once for the consume-process-produce shape a stream processor has.

Both consumers now read with `isolation.level=read_committed`, so an aborted or
in-flight transactional write is invisible to them. Nothing in the demo produces
transactionally today, and a read_committed consumer still reads
non-transactional records unchanged, so this costs nothing and removes a way to
act on a write that was never committed.

Transactions themselves are deliberately not used here, because the chapter is
explicit that neither of the demo's consumers is the shape they cover:

* `accounting` reads from Kafka and writes to Postgres. There is no mechanism to
  commit rows to a database and offsets to Kafka in one transaction — the chapter's
  advice is to keep the offsets in the database alongside the data, or to accept
  at-least-once and make the write idempotent.
* `fraud-detection` counts and emits telemetry. Side effects outside Kafka are named
  in the chapter as the first thing exactly-once does not cover: aborting a
  transaction does not un-send anything.
* `checkout` writes an order to Kafka *and* to its own state. That is the
  update-a-database-and-publish problem the chapter answers with the outbox pattern,
  not with transactions.

So `read_committed` is the part of Chapter 8 that applies. Turning on transactions
would look like exactly-once without being it, which is worse than not having it.

## Authentication and authorization

By default the broker listens on PLAINTEXT with no authorizer: every client is
the same anonymous principal, and any of them could delete the `orders` topic.
That is a reasonable trade for a demo, and `compose.kafka-secure.yaml` is the
opt-in version that is not.

```sh
$COMPOSE -f compose.kafka-secure.yaml up -d

export KAFKA_SASL_MECHANISM=PLAIN KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD=admin-secret
./src/kafka/kafka-admin.sh acls-grant   # least privilege per service
./src/kafka/kafka-admin.sh acls
```

The overlay turns on SASL/PLAIN and `StandardAuthorizer` (the KRaft authorizer;
`AclAuthorizer` kept its ACLs in ZooKeeper, which is gone), gives each of the
three Kafka clients its own principal, and sets
`allow.everyone.if.no.acl.found=false` so that anything not granted is refused.
`acls-grant` then grants the least privilege each service actually needs:
`checkout` writes `orders` and, because it provisions the topics, also needs
`Create` and `DescribeConfigs`; each consumer reads `orders` under its own group
and writes the dead letter topic.

Verified against the running broker, in this order:

| | result |
| --- | --- |
| client with no credentials | no error at all — the SASL handshake never completes and the tool waits until it times out |
| `checkout` before `acls-grant` | `TOPIC_AUTHORIZATION_FAILED` on the first produce |
| `checkout` after `acls-grant` | produce accepted |
| `checkout` trying to consume | `Not authorized` — the grant is Write, not Read, so least privilege holds |

Four things this turned up that are easy to get wrong:

* **The internal listeners have to authenticate too.** With `CONTROLLER` left on
  PLAINTEXT the broker registers itself as `User:ANONYMOUS`, and the moment an
  authorizer exists ANONYMOUS has no `CLUSTER_ACTION` — so the cluster never forms.
  It fails as `CLUSTER_AUTHORIZATION_FAILED` on `BROKER_REGISTRATION`, which reads
  like a client problem and is not one.
* **A client with no credentials hangs rather than failing.** Nothing tells it
  that authentication was required. The admin script therefore takes credentials
  from the environment and passes `--command-config` to every tool.
* **The broker's own healthcheck is one of those clients.** It lists topics to
  prove the broker is serving metadata, and on this listener that listing needs
  credentials like any other request. Without them it waits out the full timeout
  instead of failing, the broker never reports healthy, and every service that
  depends on it sits at `Waiting` indefinitely — a broker that looks dead
  because a client was never allowed to ask. The overlay therefore overrides the
  healthcheck with one that authenticates.
The labs take the same three variables, so they run against the secure broker too:

```sh
export KAFKA_SASL_MECHANISM=PLAIN KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD=admin-secret
./src/kafka/streams-lab.sh seed poison
```

Without them the lab does not report an authentication problem — the broker
closes the connection and the Java client retries, printing `Bootstrap broker
kafka:9092 (id: -1 rack: null isFenced: false) disconnected` a few times a
second and never getting past it. That line means credentials, not a broker that
is down: an absent broker fails differently, with `Couldn't resolve server ...
DNS resolution failed`.

* **`SASL_PLAINTEXT` authenticates without encrypting**, so these passwords
  cross the network in the clear. Production wants `SASL_SSL`, which needs a CA,
  a keystore per broker and a truststore per client — deliberately out of scope
  here, and the reason the overlay is opt-in.

The clients ended up asymmetric in one respect worth recording: the Java and
.NET clients implement the SCRAM mechanisms themselves, so naming
`SCRAM-SHA-512` in configuration is enough, while Sarama ships no SCRAM client
at all and expects the application to supply one. The Go producer therefore
supports PLAIN only, which is what the overlay uses. SCRAM is also awkward under
KRaft for a different reason: the first credential has to exist before any
client can authenticate, so it has to be seeded when the storage is formatted
rather than configured afterwards.

## Mirroring to a second cluster

`compose.kafka-mirror.yaml` adds a second single-broker cluster and MirrorMaker
2 copying `orders` and `orders.dlq` into it — the active-standby shape of
Chapter 10, where everything is produced and consumed in the primary and the
standby exists to be failed over to.

```sh
$COMPOSE -f compose.kafka-mirror.yaml up -d
./src/kafka/kafka-mirror.sh status
./src/kafka/kafka-mirror.sh verify
./src/kafka/kafka-mirror.sh failover-offsets accounting
```

Mirrored topics arrive **renamed**: `orders` in the primary becomes
`primary.orders` in the standby, prefixed with the source cluster's alias. That
is not cosmetic — without it, mirroring in both directions would copy the same
record back and forth for ever, and it is also what lets a consumer choose
between local and remote data by subscription pattern.

Offsets do not survive the copy unchanged, and that is the part worth seeing. With
`sync.group.offsets.enabled` the `accounting` group appears in the standby cluster
against `primary.orders`, but the numbers differ:

| partition | committed in primary | translated in standby |
| --- | --- | --- |
| 0 | 8 | 8 |
| 1 | 10 | 10 |
| 2 | 7 | **1** |
| 3 | 0 | 0 |

The mirrored topic was written by MirrorMaker, so record N sits at a different
offset; what lands in the standby is a translation. A consumer that fails over
therefore resumes *near* where it stopped, not exactly there — which is why a
failover plan has to tolerate some reprocessing, and why the chapter treats "no
data loss" and "no duplicates" as separate promises. Only the second one is
unavailable.

Two defaults cost time here and are now set explicitly:

* **`replication.factor` defaults to 2.** It covers every topic MirrorMaker
  creates in the target, so against a single-broker standby every creation fails
  with `InvalidReplicationFactorException` — and only the heartbeat and
  checkpoint topics name themselves in the error, so it reads like a problem
  with those.
* **`refresh.topics.interval.seconds` defaults to ten minutes.** A topic created
  after MirrorMaker starts is not mirrored until then, with nothing in the log
  to explain the silence. Since the demo's own topics are provisioned by
  checkout at startup, that is the normal case rather than an edge one. The line
  to read is the connector's own `replicating N topic-partitions
  primary->standby: [...]`, which lists exactly what it settled on.

## Kafka Connect, and why the demo has none

Chapter 9 is about moving data between Kafka and other systems, and its own
criteria are the reason nothing here uses Kafka Connect. Connect earns its place
when you do not own the code at one end — a database, an object store, a search
index — so that a connector plus configuration replaces an application you would
otherwise write and operate. The demo owns both ends of every hop: checkout
produces orders it created, and accounting and fraud-detection are services with
their own business logic, which is the case the chapter points at the plain
producer and consumer APIs.

Adding a Connect worker would also mean adding a service to the demo, which
`AGENTS.md` asks to be agreed with the maintainers first. The parts of the
chapter that do apply are already in the pipeline and named in this file: a
schema that is not JSON-by-accident (protobuf via `pb/demo.proto`), errors that
are handled rather than logged (the retry and dead letter paths above), and the
offset bookkeeping that makes a restart continue rather than replay from the
start.

## Upstream images drift

Every service declares both an `image:` and a `build:`, and the image tag is
`${IMAGE_NAME}:${DEMO_VERSION}-<service>` with `DEMO_VERSION=latest`. So an
`up` without a build pulls **upstream's rolling `latest`**, while this tree's
`compose.yaml` and `.env` sit at `IMAGE_VERSION=3.0.0`. The two drift apart,
and they do not always drift harmlessly.

The visible failure is `frontend-proxy`. Its config is rendered in the
container by `envsubst < envoy.tmpl.yaml`, and `envsubst` turns a variable it
was not given into an empty string rather than complaining. Upstream added a
cluster for the load generator's web UI; the pulled image's template therefore
asks for `LOCUST_WEB_HOST`, this file set does not pass it, and Envoy rejects a
bootstrap with an empty address:

```text
caused by SocketAddressValidationError.Address: value length must be at
least 1 characters
```

The index Envoy reports is into the *image's* template, not this repository's,
which is worth knowing before counting clusters in the file on disk to find the
culprit. Compare the two directly instead:

```sh
docker run --rm --entrypoint sh ghcr.io/open-telemetry/demo:latest-frontend-proxy \
  -c 'grep -o "\${[A-Z0-9_]*}" envoy.tmpl.yaml | sort -u' > /tmp/image-vars.txt
grep -o '\${[A-Z0-9_]*}' src/frontend-proxy/envoy.tmpl.yaml | sort -u > /tmp/repo-vars.txt
diff /tmp/repo-vars.txt /tmp/image-vars.txt
```

Lines marked `>` are what the image wants and this checkout has never heard of.
The fix is to stop running someone else's build:

```sh
make build service=frontend-proxy
```

It writes to the same `latest-frontend-proxy` tag, so the next `up` uses it.

The same drift is why [Getting started](#getting-started) begins by building:
`kafka`, `checkout`, `accounting` and `fraud-detection` carry this branch's
changes, and pulling upstream's copies gets you a broker that creates topics
automatically and a checkout that does not provision `orders` at
`replication.factor=3`.

But naming four services was not enough, twice over. Both `frontend-proxy` and
`load-generator` were left off because this branch never modified them — true,
and beside the point: what matters is whether the image and this tree's
`compose.yaml` agree, not whether the source changed.

`load-generator` is the second instance, and it is quieter than the first. This
tree drives **k6** and its healthcheck is `pgrep k6`; the image upstream
publishes at `latest` is still **Locust**, which has neither k6 nor `pgrep`, so
the check exits 127 and the container sits `unhealthy` forever:

```text
{"Status":"unhealthy","FailingStreak":61,
 "Log":[{"ExitCode":127,"Output":"/bin/sh: 1: pgrep: not found\n"}]}
```

Nothing crashes. The demo comes up, the container runs, and the only symptom is
that `orders` stays empty — which reads like a Kafka problem and is not one. If
a Kafka exercise here reports no traffic, check this before anything else:

```sh
./src/kafka/kafka-admin.sh lag       # LOG-END-OFFSET should be climbing
docker inspect load-generator --format '{{.State.Health.Status}}'
```

## Just the brokers

`make start-kafka-cluster` starts the demo *and* a three-broker Kafka: the
frontend, Jaeger, Grafana, Prometheus, OpenSearch, load generator and the rest,
two dozen images. The labs and tests here need none of it — they create their
own topics and run their own producers and consumers — so there is a target
that starts the brokers alone:

```sh
make start-kafka-brokers
```

One image instead of twenty-five, which on a slow link is the difference
between working and a registry timeout half an hour in. It returns once all
three brokers pass their healthchecks, so the next command finds a broker that
can serve metadata rather than one that has merely opened a port. It is safe to
re-run: unlike the other start targets it does not pass `--force-recreate`, and
these brokers keep their log directories inside the container, so recreating
them would throw away every topic.

Enough for:

```sh
./src/kafka/replication-lab.sh matrix     # the replication-factor table
./src/kafka/consumer-lab.sh commits       # chapter 4's offset commits
make run-kafka-rebalance-test             # rebalance timing, static membership
make run-kafka-reliability-test           # acknowledged records survive a leader
```

Not enough for anything that reads the demo's own traffic: the `orders` topic
is provisioned by `checkout` when it starts, and nothing here starts checkout.
For that, and for the Grafana dashboards, use `make start-kafka-cluster`.
`make stop` tears down either.

## Running with a replicated Kafka

The default demo runs a single broker, which can only hold one replica per
partition. `acks=all` is then equivalent to `acks=1`, and rack awareness has
nothing to choose between — the settings above are as durable as a one broker
topology allows.

To exercise `replication.factor=3` and `min.insync.replicas=2`, start the demo
with the replicated Kafka layer, which runs three brokers in three racks:

```sh
make start-kafka-cluster
```

or

```sh
$COMPOSE -f compose.kafka-cluster.yaml up
```

This costs roughly 2 GB of memory on top of the full demo (two more brokers at
1024M each). With it, losing one broker keeps the topic writable, and losing two
makes it read-only rather than silently dropping orders.

`test/kafka-isr/run-isr-test.sh` measures that rather than asserting it in prose:

```sh
make run-kafka-isr-test                    # all scenarios
./test/kafka-isr/run-isr-test.sh --list    # what each one checks
```

It kills a replica and times how long the ISR takes to shrink -- around ten
seconds, which is the broker session expiring and not `replica.lag.time.max.ms`,
three times longer. Then it shows that one dead broker produces two different
verdicts depending on `min.insync.replicas` alone: at the minimum the partition
is under-replicated and at-min-ISR but still takes `acks=all` writes, while below
it the same failure is under-min-ISR and refuses them. It also checks that
leadership left the dead broker and that the ISR repairs itself on restart. Three
brokers required; it skips on one.

## Watching the broker in Prometheus and Grafana

The demo already collects Kafka metrics: the collector's `kafkametrics` receiver
scrapes the broker every ten seconds and pushes the result to Prometheus over
OTLP. So there is nothing to set up -- only something to know, because the
metric names are not what you would guess.

```promql
sum by (group) (kafka_consumer_group_lag_ratio)          # who is falling behind
sum(deriv(kafka_partition_current_offset_ratio[5m]))     # records per second
kafka_consumer_group_members                             # is anything consuming
```

A third thing to know before the traps: **`up` returns nothing here, and that
is correct.** `up` is a scrape metric, and this Prometheus scrapes nobody -- it
runs with `--web.enable-otlp-receiver` and is written to by the collector. So
`query=up` answering with an empty result vector says nothing about its health.
Ask for something the collector actually sends instead:

```sh
curl -s 'localhost:9090/api/v1/query?query=kafka_brokers'
#   ... "value":[...,"3"]   <- the three-broker cluster is reporting
```

Two traps are worth carrying away even if you read nothing else. Several of
these metrics end in **`_ratio` and are not ratios** -- Prometheus appends the
unit, and the receiver declares them dimensionless -- so
`kafka_consumer_group_lag` returns nothing, silently. And the offset metrics are
**gauges**, so `deriv()` is the right function; `rate()` returned a measurably
different number (4.38 against 5.74) on the same data, because it treats a
falling offset as a counter reset.

See [`METRICS-MANUAL.md`](METRICS-MANUAL.md) for every name, the labels
each carries, the queries above with their measured output, and how to put them
on a Grafana panel.

Reading a metric is one thing; trusting it to fire when something breaks is
another. `test/kafka-monitoring/run-monitoring-test.sh` injects the failure and
checks that both sides report it:

```sh
make run-kafka-monitoring-test                          # names, lag and urp
./test/kafka-monitoring/run-monitoring-test.sh --list   # what each scenario asserts
```

It kills a broker and asserts that the CLI marks the topic under-replicated and
at-min-ISR while `kafka_brokers` falls and the under-replicated count rises,
then that both return once the broker is back. It uses its own topic, restores
the broker even if interrupted, and skips rather than fails when prometheus or
the three-broker cluster is not up. The two totals differ by design: the CLI
counts internal topics such as `__consumer_offsets`, and the receiver does not
report them at all.

## Stream processing lab

The chapters of *Mastering Kafka Streams and ksqlDB* that go beyond the producer
and consumer APIs are covered by a separate, opt-in lab that reads the same
`orders` topic: six Kafka Streams topologies (chapters 2 to 7) and a set of
ksqlDB scripts (chapters 8 to 12), each exercise stating what it is meant to
show before it runs.

```sh
$COMPOSE -f compose.kafka-streams.yaml up -d
./src/kafka/streams-lab.sh topics
./src/kafka/streams-lab.sh seed catalog
./src/kafka/streams-lab.sh run stateless
```

On the three-broker cluster, add the two overlays that carry the difference —
`compose.kafka-streams-cluster.yaml` and `compose.kafka-ksqldb-cluster.yaml`,
each after the overlay it amends. This is not a nicety: the cluster's brokers
set `min.insync.replicas=2`, a new topic inherits it, and the single-replica
internal topics the base overlay asks for can never satisfy it, so Kafka
Streams' own changelog writes come back `NOT_ENOUGH_REPLICAS`. See
[Running against the three broker cluster](STREAM-PROCESSING-LAB.md#running-against-the-three-broker-cluster).

See [`STREAM-PROCESSING-LAB.md`](STREAM-PROCESSING-LAB.md). Nothing in the
lab changes the demo; it is compose overlays and two scripts, and the demo
behaves identically when they are not up.

## Multi-threaded consumer lab

`accounting` and `fraud-detection` both process records on the thread that
polled them, which is the right shape for work that takes microseconds. When
processing takes long enough that a batch can outlast `max.poll.interval.ms`,
the alternative is to move processing off the poll thread — and to pay for it
with the ordering and offset guarantees that were previously free.

A second opt-in lab implements the three threading models from Confluent's
[Multi-Threaded Message Consumption with the Apache Kafka Consumer][mtc-article]
and measures what each one costs:

```sh
$COMPOSE -f compose.kafka-consumer.yaml up -d
./src/kafka/consumer-lab.sh topics
./src/kafka/consumer-lab.sh seed 300
./src/kafka/consumer-lab.sh run multi-threaded
./test/kafka-consumer-tests.sh          # the six experiments, as assertions
```

[mtc-article]: https://www.confluent.io/blog/kafka-consumer-multi-threaded-messaging/

See [`MULTI-THREADED-CONSUMER.md`](MULTI-THREADED-CONSUMER.md) for the numbers
and what they mean. Like the stream processing lab, nothing here changes the
demo.

The same lab carries chapter 4's other half — what a consumer commits, and when:

```sh
./src/kafka/consumer-lab.sh commits            # all six scenarios
./src/kafka/consumer-lab.sh commits backwards  # or one of them
```

Six scenarios on a one-partition topic of their own, so a printed offset is
also a record number: what number a commit stores (the next one to read, not
the last one handled), how much finished work an automatic commit leaves
uncommitted (50 records at the top of a five-second interval, 30 redelivered
after a crash), how an automatic commit acknowledges work that never happened
(45 records committed and never processed), what `commitSync` costs the poll
loop that `commitAsync` does not (241ms against 61ms over 200 iterations), why
a retried `commitAsync` walks the group backwards (50 records replayed), and
the `+1` that a hand-written mid-batch commit needs.
[`COMMITS-AND-OFFSETS.md`](COMMITS-AND-OFFSETS.md) has the measured output.

## Transactions lab

Chapter 8 is the one chapter this demo deliberately does not implement: both
consumers have side effects outside Kafka, which is the shape transactions do
not cover, so the demo is right to leave them alone. That left the chapter's
guarantees with nowhere to be seen, which is what a third opt-in lab is for. It
runs on its own topics and its own `transactional.id`, so the demo's data is
untouched:

```sh
./src/kafka/transactions-lab.sh topics
./src/kafka/transactions-lab.sh run          # all nine scenarios
./src/kafka/transactions-lab.sh run open     # or one of them
make run-kafka-transactions-lab              # topics, then all of them
```

Nine scenarios: zombie `fencing`, what an `abort` leaves behind, what an
**`open`** transaction does to readers held at the last stable offset, who
resolves one on `timeout` when the producer never does, `atomic` writes across
two topics, `eos` with offsets inside the transaction, and the duplicates
`idempotence` does **not** remove.

Two of them are about the edges. **`perf`** measures what a transaction
costs: a millisecond or three, charged per transaction rather than per
message, so the same 2,000 records pay it two thousand times at one message
each and twice at a thousand. Its other half times a `read_committed`
consumer waiting 3.5s for a record a *different* producer committed
instantly, stuck behind an open transaction it has nothing to do with.
**`sideeffects`** takes chapter 8's list of what transactions do not solve
and performs an external effect inside a transaction that then aborts -- the
Kafka half rolls back, the other half stands.

See [`TRANSACTIONS-LAB.md`](TRANSACTIONS-LAB.md) for the measured output
of each.
