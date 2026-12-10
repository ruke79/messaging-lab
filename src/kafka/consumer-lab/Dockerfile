# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0


# Both JDKs this lab is built for, because the virtual thread question has a
# different answer on each: before JDK 24 (JEP 491) a virtual thread that blocks
# inside a `synchronized` block pins its carrier, and the Kafka producer has such a
# path when its buffer fills. 21 is the version that introduced virtual threads,
# 25 is the first LTS without the pinning, and the overlay
# compose.kafka-consumer-jdk25.yaml selects the second pair.
ARG BUILDER_IMAGE=docker.io/library/gradle:9.6.1-jdk21@sha256:a91a96d5f8530b4a6766f6502f563510bb5df157dc864ef50659c4214611a3d9
ARG RUNTIME_IMAGE=eclipse-temurin:21-jre

FROM --platform=${BUILDPLATFORM} ${BUILDER_IMAGE} AS builder

WORKDIR /usr/src/app/

COPY ./src/kafka/consumer-lab/ ./

RUN gradle shadowJar

# -----------------------------------------------------------------------------

FROM ${RUNTIME_IMAGE}

WORKDIR /usr/src/app/

COPY --from=builder /usr/src/app/build/libs/consumer-lab-1.0-all.jar consumer-lab.jar

# The thread pool is sized from the container's CPU allowance, and the JVM only sees
# that allowance if it is told to look. Without this the pool is sized from the host's
# core count, which on a laptop running the whole demo is a very different number.
# -XX:MaxRAMPercentage rather than a fixed -Xmx, so the heap tracks the container's
# memory limit instead of having to be kept in step with it by hand. 75% of the 400M
# this service is given is the 300M an explicit -Xmx used to state. An -Xmx alongside it
# would win and make the percentage dead config, which is what was here before.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"

ENTRYPOINT [ "java", "-jar", "consumer-lab.jar" ]
