# SPDX-License-Identifier: Apache-2.0

DOCKER_COMPOSE ?= docker compose
COMPOSE_ENV = --env-file .env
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
	$(DOCKER_COMPOSE) $(COMPOSE_ENV) down --remove-orphans --volumes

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
