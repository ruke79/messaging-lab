<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- This is a copy for safekeeping. The working copy lives outside any
     repository, because it is shared by every project on the machine, not
     owned by this one. -->

# One Grafana, many projects

A Grafana per project means a Grafana per project: separate dashboards, separate
ports, separate logins, and no way to look at two projects at once. This runs
one instance and lets each project contribute only what is specific to it — its
datasources, optionally its dashboards, and the name of the Docker network its
services are on.

```shell
./grafana-shared.sh status     # is Grafana here at all, and what is registered
./grafana-shared.sh up         # create or start it
./grafana-shared.sh add ...    # register a project
```

## What it checks first

`status` and `up` look for Grafana in two places before doing anything:

* **A packaged install** — `grafana-server` on `PATH`, or `/etc/grafana`. If one
  is found, `up` refuses to start a container as well, because both would try to
  bind port 3000 and one of them would lose. Provision into
  `/etc/grafana/provisioning` instead.
* **The shared container** — `grafana-shared`. If it exists it is started; if it
  is already running nothing happens. `up` is safe to run any number of times.

Neither found, `up` creates the container: image `grafana/grafana:13.1.0`, its own
network and volume, `--restart unless-stopped` so it survives a reboot, and this
directory's `provisioning/` mounted read-only.

Everything is overridable by environment variable — `GRAFANA_SHARED_PORT`,
`GRAFANA_SHARED_IMAGE`, `GRAFANA_SHARED_ADMIN_PASSWORD` and so on.

## Ports

`up` checks the port before binding it, and asks Docker rather than the kernel first,
because the useful answer is a container name and not a socket:

```console
$ ./grafana-shared.sh up
port 3000 is already published by container 'port-squatter'.
using port 3001 instead. Pin one with --port or GRAFANA_SHARED_PORT.
grafana-shared is running on http://localhost:3001
```

Pin a port and a collision is an error instead of a workaround, because a pinned
port is a statement that this one matters:

```console
$ ./grafana-shared.sh up --port 3000
port 3000 is already published by container 'port-squatter'.
refusing to start on a port that is taken; pick another with --port
```

Once the container exists its published port is fixed, so `up` reports the real
one rather than the one you asked for, and says how to change it:

```console
$ ./grafana-shared.sh up --port 3005
grafana-shared is running on http://localhost:3001
note: you asked for 3005 but the container publishes 3001.
Recreate it to change that: docker rm -f grafana-shared && ./grafana-shared.sh up --port 3005
```

`status` reports the same thing before anything is created.

Worth knowing about this repository's own demo, since it is the obvious thing to
worry about: **it does not take port 3000.** Its compose file publishes Grafana
as `ports: ["3000"]`, a single value, which asks Docker for container port 3000
on a *random* host port — the demo's Grafana is reached through the frontend
proxy at `/grafana/`, not directly. `prometheus` (9090) and `frontend-proxy`
(8080, 10000) are the fixed ones. The RabbitMQ project publishes 5672, 15672,
15692, 16686 and 8080. None of them is 3000.

## Replacing a project's own Grafana

A project that already runs its own Grafana already has a provisioning tree.
Adopt it, and that project no longer needs its own instance:

```shell
./grafana-shared.sh add opentelemetry-demo \
    --from-provisioning ~/opentelemetry-demo/src/grafana/provisioning \
    --network opentelemetry-demo
```

Every datasource file in that tree is merged into this project's one file, and
the dashboards are copied and given a provider pointing at the copy — the
adopted providers cannot be reused because their paths only exist inside that
project's own container. Done on this machine, the demo's three datasources and
ten dashboards moved across into a folder named after the project.

To stop the demo's own Grafana afterwards, scale it away and point the proxy at
the shared instance:

```shell
docker compose -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
    up -d --scale grafana=0
# and, so that /grafana/ still resolves, run with GRAFANA_HOST=grafana-shared
```

The proxy reads `${GRAFANA_HOST}` and `${GRAFANA_PORT}` from the environment, so
pointing it at the shared container is a variable rather than a patch. This part
is written from reading the compose files, not from running them: the demo's
images could not be pulled on the machine this was built on.

## Registering a project

Three ways, in increasing order of how much the project has to say.

**Inline**, for a project with one or two datasources and no dashboards:

```shell
./grafana-shared.sh add kafka-labs \
    --network opentelemetry-demo \
    --datasource "prometheus=prometheus=http://prometheus:9090" \
    --datasource "jaeger=jaeger=http://jaeger:16686"
```

**From a directory**, when the project has dashboards or datasources that need real
configuration:

```shell
./grafana-shared.sh add rabbitmq \
    --project-dir /home/user/rabbitmq-order-pipeline \
    --from examples/rabbitmq-order-pipeline
```

The directory holds `datasources.yaml` in Grafana's own provisioning format and
an optional `dashboards/*.json`. Nothing is invented: those are the files
Grafana already understands, so a project that already has them can be
registered as it stands.

**From the project itself**, which is where these files belong once a project is
settled:

```shell
./grafana-shared.sh add rabbitmq --project-dir /home/user/rabbitmq-order-pipeline
# reads /home/user/rabbitmq-order-pipeline/grafana/{datasources.yaml,dashboards/}
```

`--project-dir` also guesses the Docker network as `<directory>_default`, which
is what compose names it. Give `--network` explicitly when the compose file
names it something else — the OpenTelemetry demo's network is just
`opentelemetry-demo`.

Re-running `add` for the same project replaces that project's files and leaves every
other project alone. Each project owns exactly one datasource file and one dashboard
folder, both named after it, so there is nothing to merge and nothing to collide.

## The part that is actually about networking

A datasource URL like `http://prometheus:9090` only resolves if the Grafana
container is on the same Docker network as `prometheus`. `add` connects it, and
`attach` reconnects everything later:

```shell
./grafana-shared.sh attach
```

This matters because the failure is quiet. A datasource pointing at a name Grafana
cannot resolve saves without complaint and fails only when a panel queries it, which
reads like a Grafana problem and is a networking one. `add` says so when a project's
network does not exist yet:

```text
rabbitmq: network rabbitmq-order-pipeline_default does not exist yet (project not started?)
```

Start the project, run `attach`, and the datasource starts working. Nothing needs
re-registering.

## Removing a project

```shell
./grafana-shared.sh remove rabbitmq
```

This deletes the files, disconnects the network, **and** deletes the datasources
and the dashboard folder through Grafana's API. The last part is not redundant:
Grafana treats provisioning as "make sure these exist", never as "and nothing
else", so a datasource whose file has been deleted stays in the database and
keeps working. Deleting the file alone leaves a working datasource nobody can
find the definition of.

## Applying changes without a restart

```shell
./grafana-shared.sh reload
```

`add` and `remove` already do this. It calls Grafana's provisioning reload
endpoints, so adding one project does not interrupt the dashboards of every
other project sharing the instance. A restart also works and is heavier than it
needs to be.

## Layout

```text
grafana-shared.sh              the script
provisioning/
  datasources/<project>.yaml   one file per project, replaced on re-add
  dashboards/<project>.yaml    the provider, generated
  dashboards/<project>/*.json  the dashboards themselves
projects/<project>.conf        which networks that project needs
examples/                      ready-made parameters for two real projects
```

`provisioning/` is the source of truth and is a plain directory: it can be committed,
copied to another machine, or edited by hand, and `reload` picks it up.

## Verified

Against Grafana 13.1.0 on this machine:

* `up` created the container and it reported healthy.
* A project registered inline with a Prometheus datasource: the datasource
  health check returned `Successfully queried the Prometheus API` — proving the
  network attach, not just that the record saved.
* A project registered from a directory: two datasources and one dashboard,
  appearing in a Grafana folder named after the project.
* Registering before the project was up reported the missing network; after
  starting the project, `attach` connected it and the Postgres datasource
  returned `Database Connection OK`.
* `remove` left no datasource behind — which it did on the first attempt, before
  the API deletes were added.
* With another container holding 3000, `up` reported which container held it and
  started on 3001; `up --port 3000` refused instead; and `up --port 3005`
  against the existing container reported the port it actually publishes.
* `--from-provisioning` over the demo's own tree adopted 3 datasources and 10 dashboards
  into a folder named after the project.
