# SPDX-License-Identifier: Apache-2.0

DOCKER_COMPOSE ?= docker compose
COMPOSE_ENV = --env-file .env
# Every overlay, so a teardown or a query also sees the scaled replicas and the
# slow consumer used by test/compare-prefetch.sh.
COMPOSE_ALL = -f compose.yaml -f compose.scale.yaml -f compose.straggler.yaml
# Extra overlays for targets that recreate a service. On the cluster a recreated
# producer needs the cluster overlay, or it comes back pointing at one node:
#   make reset-topology COMPOSE_EXTRA="-f compose.yaml -f compose.cluster.yaml"
COMPOSE_EXTRA ?=
RABBIT = $(DOCKER_COMPOSE) $(COMPOSE_ENV) exec -T rabbitmq
PSQL = $(DOCKER_COMPOSE) $(COMPOSE_ENV) exec -T orders-db psql -qtA -U orders -d orders -c

.PHONY: build
build:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) build

.PHONY: start
start:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) up --detach --remove-orphans
	@echo ""
	@echo "Management UI: http://localhost:15672 (demo / demo)"
	@echo "Place an order: make place-order"

.PHONY: stop
stop:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_ALL) down --remove-orphans --volumes

.PHONY: logs
logs:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) logs -f producer accounting notify

# What the broker is actually routing, which is the part a Kafka topology has no
# equivalent of.
.PHONY: topology
topology:
	@echo "--- queues ---"
	@$(RABBIT) rabbitmqctl list_queues name type durable messages messages_unacknowledged
	@echo ""
	@echo "--- bindings ---"
	@$(RABBIT) rabbitmqctl list_bindings source_name routing_key destination_name

.PHONY: place-order
place-order:
	curl -sS -X POST localhost:8080/orders -H 'Content-Type: application/json' \
		-d '{"customerId":"alice","amountUnits":42,"currency":"USD"}'
	@echo ""

.PHONY: place-high-value
place-high-value:
	curl -sS -X POST localhost:8080/orders -H 'Content-Type: application/json' \
		-d '{"customerId":"bob","amountUnits":9000,"currency":"USD"}'
	@echo ""

# Fails in accounting twice, so it walks the first two rungs of the retry ladder
# and then succeeds.
.PHONY: place-retrying
place-retrying:
	curl -sS -X POST localhost:8080/orders -H 'Content-Type: application/json' \
		-d '{"customerId":"carol","amountUnits":42,"failTimes":2}'
	@echo ""

# Cannot be parsed by anyone, so both consumers reject it to the dead letter queue.
.PHONY: place-poison
place-poison:
	curl -sS -X POST localhost:8080/orders -H 'Content-Type: application/json' \
		-d '{"customerId":"dave","amountUnits":42,"poison":true}'
	@echo ""

.PHONY: dead
dead:
	@$(RABBIT) rabbitmqctl list_queues name messages | grep -E 'orders.dead|retry' || true

.PHONY: counts
counts:
	@echo -n "orders recorded:    "; $(PSQL) "select count(*) from orders;"
	@echo -n "outbox unpublished: "; $(PSQL) "select count(*) from outbox where published_at is null;"
	@echo -n "accounting entries: "; $(PSQL) "select count(*) from accounting_entry;"

.PHONY: verify
verify:
	./test/verify-no-loss.sh

# --- phase 5: flow control -------------------------------------------------

.PHONY: start-scaled
start-scaled:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) -f compose.yaml -f compose.scale.yaml up --detach --remove-orphans
	@echo ""
	@echo "Running $${CONSUMER_REPLICAS:-3} replicas of each consumer."
	@echo "See who did the work: make distribution"

# Queue arguments are fixed at declare time, so max length, priority and single
# active consumer only take effect on a queue that does not exist yet.
.PHONY: reset-topology
reset-topology:
	@# The producer has to be down first. A running one re-declares the queue with
	@# the arguments it started with the moment it reconnects, so the new settings
	@# would be racing the old ones.
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_EXTRA) stop producer >/dev/null 2>&1 || true
	@for q in accounting notify orders.dead orders.unroutable orders.stream 		accounting.retry.5s accounting.retry.30s accounting.retry.5m; do 		$(RABBIT) rabbitmqctl delete_queue $$q >/dev/null 2>&1 && echo "deleted queue $$q" || true; 	done
	@# Exchange arguments are fixed at declare time too, and the alternate exchange on
	@# orders is one of them. rabbitmqctl has no delete_exchange, so this is the
	@# management API; the credentials come from .env rather than being repeated here.
	@. ./.env; for x in orders orders.dead orders.unroutable accounting.redeliver notify.redeliver; do 		curl -fsS -u $$RABBITMQ_USER:$$RABBITMQ_PASSWORD -X DELETE 			"http://localhost:$$RABBITMQ_MANAGEMENT_PORT/api/exchanges/%2F/$$x" >/dev/null 2>&1 			&& echo "deleted exchange $$x" || true; 	done
	@echo "recreating the producer so it declares them again"
	@# force-recreate rather than restart: a restarted container keeps the
	@# environment it was created with, so a changed setting would not apply.
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_EXTRA) up --detach --force-recreate --no-build producer >/dev/null
	@# Deleting a queue takes its consumers' subscriptions with it, and nothing puts
	@# them back: the clients hold a connection to a queue that no longer exists, and
	@# recovery does not re-subscribe because the producer owns the topology. Without
	@# this the queues come back and simply never drain.
	@echo "recreating the consumers, whose subscriptions went with the queues"
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_EXTRA) up --detach --force-recreate --no-build accounting notify >/dev/null 2>&1 || true
	@echo "done"

# A burst is what makes prefetch and priority visible; one order at a time never
# leaves anything in the queue to reorder or to spread around.
.PHONY: burst
burst:
	@n=$${N:-60}; echo "placing $$n orders"; 	i=0; while [ $$i -lt $$n ]; do 		i=$$((i + 1)); 		curl -sS -o /dev/null -X POST localhost:8080/orders -H 'Content-Type: application/json' 			-d "{\"customerId\":\"burst-$$i\",\"amountUnits\":$$i}" & 	done; wait; echo "placed"

.PHONY: distribution
distribution:
	@echo "orders recorded per accounting replica:"
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) -f compose.yaml -f compose.scale.yaml logs accounting 2>/dev/null 		| grep -oE '[0-9a-f]{12} recorded order' | awk '{print $$1}' | sort | uniq -c | sort -rn
	@echo "notifications sent per notify replica:"
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) -f compose.yaml -f compose.scale.yaml logs notify 2>/dev/null 		| grep -oE '[0-9a-f]{12} notifying' | awk '{print $$1}' | sort | uniq -c | sort -rn

.PHONY: compare-prefetch
compare-prefetch:
	./test/compare-prefetch.sh

# Needs NOTIFY_MAX_PRIORITY above 0 in .env and a reset-topology after it.
.PHONY: compare-priority
compare-priority:
	./test/compare-priority.sh

# --- phase 6: a cluster, alarms, and replaying ------------------------------

COMPOSE_CLUSTER = -f compose.yaml -f compose.scale.yaml -f compose.cluster.yaml

.PHONY: start-cluster
start-cluster:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_CLUSTER) up --detach --remove-orphans
	@echo ""
	@echo "Three nodes. Queue members and leaders: make cluster"
	@echo "Node 2 and 3 management UIs: http://localhost:15673 http://localhost:15674"

# Where each quorum queue's leader is and which nodes hold a copy. A queue with
# one member is not replicated, whatever its type says.
.PHONY: cluster
cluster:
	@echo "--- nodes ---"
	@$(RABBIT) rabbitmqctl -q cluster_status 2>/dev/null 		| awk '/Running Nodes/{on=1;next} on&&/^rabbit@/{print} on&&/^[A-Z]/{exit}' || true
	@echo "--- queue leaders and members ---"
	@# A queue with fewer members than there are nodes replicates to fewer nodes than
	@# you think, and nothing else will tell you: it is a normal quorum queue that
	@# happens to have one copy. Membership is fixed when the queue is declared.
	@$(RABBIT) rabbitmqctl -q list_queues name leader members 2>/dev/null \
		| awk -v n=$$(docker ps --filter 'name=^rabbitmq[0-9]*$$' --filter status=running -q | wc -l) \
			'NR==1{print; next} {c=gsub(/rabbit@/,"rabbit@"); print $$0 (c<n ? "   <-- only " c " of " n " nodes" : "")}'
	@echo "--- alarms ---"
	@$(RABBIT) rabbitmq-diagnostics -q alarms 2>/dev/null || true

# Stops one node. Everything should carry on: a quorum of three tolerates one
# loss, and each client was given all three addresses.
.PHONY: kill-node
kill-node:
	@node=$${NODE:-rabbitmq3}; echo "stopping $$node"; 	$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_CLUSTER) stop $$node

.PHONY: revive-node
revive-node:
	@node=$${NODE:-rabbitmq3}; 	$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_CLUSTER) start $$node

# Adds the missing members to every queue that has fewer than the cluster has nodes.
# This is the repair for a topology declared before the cluster finished forming, and
# the same command is what you run after genuinely adding a node.
.PHONY: grow-queues
grow-queues:
	@for node in $$(docker ps --filter 'name=^rabbitmq[0-9]*$$' --filter status=running --format '{{.Names}}'); do \
		echo "growing queues onto rabbit@$$node"; \
		$(RABBIT) rabbitmq-queues grow "rabbit@$$node" all 2>/dev/null | grep -E 'ok|error' || true; \
	done
	@$(MAKE) --no-print-directory cluster

# A memory alarm is broker wide: it blocks every publisher on every connection
# while consumers keep draining. Watermark 0 forces one immediately.
.PHONY: alarm-on
alarm-on:
	@$(RABBIT) rabbitmqctl set_vm_memory_high_watermark 0
	@echo "memory alarm raised on this node"

.PHONY: alarm-off
alarm-off:
	@$(RABBIT) rabbitmqctl set_vm_memory_high_watermark 0.6
	@echo "watermark back to 0.6"

# The other alarm. Setting the required free space above what the disk actually has
# raises it immediately, without filling anything up.
.PHONY: disk-alarm-on
disk-alarm-on:
	@$(RABBIT) rabbitmqctl set_disk_free_limit $${LIMIT:-100GB}
	@echo "disk alarm raised on this node"

.PHONY: disk-alarm-off
disk-alarm-off:
	@$(RABBIT) rabbitmqctl set_disk_free_limit $${LIMIT:-50MB}
	@echo "disk free limit back to 50MB"

# --- phase 10: tracing ------------------------------------------------------

COMPOSE_TRACING = -f compose.yaml -f compose.tracing.yaml

.PHONY: start-traced
start-traced:
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_TRACING) up --detach --remove-orphans
	@echo ""
	@echo "Jaeger UI: http://localhost:$${JAEGER_UI_PORT:-16686}"
	@echo "Then: make place-retrying && make trace ARGS=--longest"

# The newest trace as a tree, so the point is visible without a browser.
.PHONY: trace
trace:
	@./test/show-trace.sh $${ARGS:-}

# --- phase 9: partitions ----------------------------------------------------

# Splits the cluster without stopping anything, which a stopped node cannot imitate.
# Only the clustering port is blocked, so clients can still reach every node.
.PHONY: partition
partition:
	./test/partition.sh split

.PHONY: heal
heal:
	./test/partition.sh heal

.PHONY: partition-status
partition-status:
	@./test/partition.sh status

# --- phase 8: streams -------------------------------------------------------

# What the stream holds, which is the number a queue cannot have: records that have
# been read and are still there.
.PHONY: stream
stream:
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_EXTRA) exec -T producer /usr/src/app/producer stream-info

# Reads the stream again from wherever you point it. FROM takes first, last, next, an
# offset, an interval like 10m, or an RFC3339 timestamp.
#   make replay FROM=first COUNT=10
#   make replay FROM=10m
.PHONY: replay
replay:
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) $(COMPOSE_EXTRA) exec -T producer 		/usr/src/app/producer replay -from $${FROM:-first} -count $${COUNT:-20}

.PHONY: compare-stream
compare-stream:
	./test/compare-stream.sh

# --- phase 7: reconciliation ------------------------------------------------

# Places orders under each injected fault and checks the ledger balances.
# ORDERS and DWELL are forwarded: make reliability ORDERS=200 DWELL=60
.PHONY: reliability
reliability:
	./test/reliability/run.sh --orders $${ORDERS:-100} --dwell $${DWELL:-15}

# Replays the dead letter queue through the orders exchange, which is what is
# actually wanted once whatever rejected those messages has been fixed.
.PHONY: replay-dead
replay-dead:
	./test/replay-dead.sh

.PHONY: consumers
consumers:
	@echo "one active consumer per queue means x-single-active-consumer is on:"
	@$(RABBIT) rabbitmqctl list_consumers queue_name active 2>/dev/null | grep -v '^Listing'

# --- documentation ----------------------------------------------------------

# Only tracked files. The installed dependencies are not ours to lint, and
# .gitignore already knows which those are.
ALL_DOCS = $(shell git ls-files '*.md')

# Pinned, so a run here matches what the demo branches check with and does not
# drift under us. npx caches it after the first run.
MARKDOWNLINT = npx --yes -p markdownlint-cli@0.49.1 markdownlint

.PHONY: markdownlint
markdownlint:
	@for f in $(ALL_DOCS); do \
		echo $$f; \
		$(MARKDOWNLINT) -c .markdownlint.yaml $$f || exit 1; \
	done
