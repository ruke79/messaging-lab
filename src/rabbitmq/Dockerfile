# SPDX-License-Identifier: Apache-2.0

FROM rabbitmq:4.1-management

# The Prometheus plugin ships with the distribution but is not on by default.
RUN rabbitmq-plugins enable --offline rabbitmq_prometheus
