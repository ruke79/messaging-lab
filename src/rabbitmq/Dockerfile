# SPDX-License-Identifier: Apache-2.0

FROM rabbitmq:4.1-management

# All three ship with the distribution but none of them is on by default. Shovel
# moves messages between queues, which is how a dead letter queue is replayed once
# whatever rejected those messages has been fixed.
RUN rabbitmq-plugins enable --offline \
        rabbitmq_prometheus \
        rabbitmq_shovel \
        rabbitmq_shovel_management
