# SPDX-License-Identifier: Apache-2.0

DOCKER_COMPOSE ?= docker compose
COMPOSE_ENV = --env-file .env
# Every overlay, so a teardown or a query also sees the scaled replicas and the
# slow consumer used by test/compare-prefetch.sh.
COMPOSE_ALL = -f compose.yaml -f compose.scale.yaml -f compose.straggler.yaml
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
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) stop producer >/dev/null 2>&1 || true
	@for q in accounting notify orders.dead 		accounting.retry.5s accounting.retry.30s accounting.retry.5m; do 		$(RABBIT) rabbitmqctl delete_queue $$q >/dev/null 2>&1 && echo "deleted $$q" || true; 	done
	@echo "recreating the producer so it declares them again"
	@# force-recreate rather than restart: a restarted container keeps the
	@# environment it was created with, so a changed setting would not apply.
	@$(DOCKER_COMPOSE) $(COMPOSE_ENV) up --detach --force-recreate --no-build producer >/dev/null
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

.PHONY: consumers
consumers:
	@echo "one active consumer per queue means x-single-active-consumer is on:"
	@$(RABBIT) rabbitmqctl list_consumers queue_name active 2>/dev/null | grep -v '^Listing'
