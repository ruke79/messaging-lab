<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Multi-node — three brokers on three machines

[`compose.kafka-cluster.yaml`](../../compose.kafka-cluster.yaml) runs three
brokers as **one compose project on one host**. The names `kafka`, `kafka-2` and
`kafka-3` resolve on the compose network and nothing crosses a wire. That is
enough to watch replication, ISR and leader movement, but those three brokers
share a kernel, a page cache and a disk.

This overlay is the other thing: **one broker per node, each its own compose
project**. Three things that were free become explicit.

| Free before | Multi-node |
| --- | --- |
| the address | this broker has to advertise the address the others reach it on |
| identity | traffic crosses a network, so it has to be authenticated (SASL) |
| trust | something has to prove this broker is that address (a certificate SAN) |

## Once, anywhere

```shell
./src/kafka/multinode-certs.sh \
    1:kafka1.example.com:10.0.0.11 \
    2:kafka2.example.com:10.0.0.12 \
    3:kafka3.example.com:10.0.0.13
```

Each argument is `nodeid:advertised-name:ip`. The advertised name is **what the
other brokers and the clients actually dial**, which is why it is the name that
goes into the certificate's SAN.

Into `secrets/kafka-multinode/`, which git ignores:

| File | Goes to |
| --- | --- |
| `ca-cert`, `ca-key` | nowhere; only this script needs them |
| `truststore.jks` | every broker and every client |
| `node<N>/keystore.jks` | **that node only.** On another node the SAN will not match |
| `node<N>/.env.node` | that node's settings, ready to copy |

The script ends by printing the two values **every node must share**:
`KAFKA_QUORUM_VOTERS` and `KAFKA_CLUSTER_ID`. Put them in each `.env.node`.

## On each node

```shell
# 1. the repository, secrets/kafka-multinode/node<N>/ and .env.node on this node
./src/kafka/multinode.sh check          # before starting anything

# 2. the broker, and only the broker
docker compose --env-file .env --env-file .env.node \
    -f compose.yaml -f compose.full.yaml -f compose.kafka-multinode.yaml \
    up -d kafka

# 3. once all three are up
./src/kafka/multinode.sh status
```

`check` comes first because every trap below is the quiet kind: start without it
and you find out by reading backwards through logs.

It checks the required settings, that `KAFKA_CLUSTER_ID` is 22 characters, that
**`KAFKA_BIND_IP` is an address this host actually has**, that the voter list
names this node under its own name, that the keystore and truststore are
readable, that **the certificate's SAN carries the advertised name**, and whether
the other nodes answer on 9092 and 9093.

## The quiet ways this goes wrong

**Copying the wrong `.env.node` to a host.** Everything looks right and two
brokers claim the same id. It is the most common multi-node mistake, and the
reason `check` compares `KAFKA_BIND_IP` against this host's real addresses.

**Treating `KAFKA_LISTENERS` and `KAFKA_ADVERTISED_LISTENERS` as one thing.**
The first is what to bind **inside** the container (`0.0.0.0`); the second is
what **others dial**. A broker that advertises a name nobody can resolve joins
the quorum and then hands out metadata nobody can act on.

**Confusing `KAFKA_BIND_IP` with `DOCKER_BIND_IP`.** The other brokers must
reach 9092 and 9093, so **those two ports** cannot stay on loopback. That is not
a reason to set `DOCKER_BIND_IP=0.0.0.0`, which would publish Postgres, Valkey,
OpenSearch and the Envoy admin port along with them. Hence a separate variable
for the broker's own ports.

**Leaving the CONTROLLER listener unauthenticated.** The broker registers itself
as `User:ANONYMOUS`, and the moment an authorizer exists ANONYMOUS has no
`CLUSTER_ACTION`, so **the cluster cannot form at all**. It fails as
`CLUSTER_AUTHORIZATION_FAILED` on `BROKER_REGISTRATION`, which reads like a
client problem.

**A certificate whose SAN omits the advertised name.** Kafka verifies hostnames
by default (`ssl.endpoint.identification.algorithm=https`). A SAN that does not
list the address dialled is reported as a **handshake failure**, never as a name
mismatch. It is also why the CA has to re-apply the SAN with `-extfile` when it
signs, which `multinode-certs.sh` does.

**Keeping the data in the container.** The single-host demo puts the broker log
in the container filesystem: a recreate costs a topic nobody minded losing. Here
it costs this broker's share of the cluster, and the other two have to replicate
all of it back. Hence a named volume.

**Trusting the host firewall.** Ports Docker publishes are not filtered by ufw
or firewalld, because Docker's iptables chain runs first. Bind 9092 and 9093 to
the private address and filter with security groups or VPC rules, which live
**outside** the host.

## What is not wired yet — the demo's three clients

The brokers now require SASL_SSL, so what can talk to this cluster today is the
**CLI and the lab tooling** (`kafka-admin.sh`, `multinode.sh`). The demo's
`checkout`, `accounting` and `fraud-detection` know SASL but not TLS. Each needs
one thing:

| Service | Client | What it still needs |
| --- | --- | --- |
| `checkout` | Sarama (Go) | a `tls.Config` holding the CA, and SASL_SSL |
| `accounting` | Confluent .NET | `SslCaLocation`, `SecurityProtocol=SaslSsl` |
| `fraud-detection` | Kafka Java | `ssl.truststore.location` and its password |

So there are two choices: leave the demo's services on a single-host broker and
use the multi-node cluster from the CLI and the labs, or wire TLS into the three
clients. The second is left as separate work.

## What was verified

The environment this was written in has no Docker daemon, so **the cluster was
never started**. That is why there are no measurements here, and this is what was
and was not checked.

| Verified | How |
| --- | --- |
| the certificate material | `multinode-certs.sh` was run. Each node's SAN differs and carries both `DNSName` and `IPAddress`, the chain is two long, and `openssl verify` accepts all three against the CA |
| `KAFKA_CLUSTER_ID` length | 22 characters (the first implementation produced 18, and was fixed) |
| the compose file | `docker compose config` resolves the ports onto `KAFKA_BIND_IP`, keeps the advertised and bound addresses distinct, and mounts the secrets read-only |
| script syntax | `sh -n`, and `multinode.sh plan` run for real |

| Not verified | Why |
| --- | --- |
| cluster formation, quorum, replication | no Docker |
| the SASL_SSL handshake | same |
| the Docker paths in `multinode.sh check` and `status` | same |
