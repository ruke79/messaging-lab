# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0


FROM --platform=${BUILDPLATFORM} docker.io/library/gradle:9.6.1-jdk17@sha256:7364ce528f33bb6038672bcef990d524f1ad8fbc292935819c235db886d0fae7 AS builder

WORKDIR /usr/src/app/

COPY ./src/kafka/transactions-lab/ ./

RUN gradle shadowJar

# -----------------------------------------------------------------------------

FROM eclipse-temurin:17-jre

WORKDIR /usr/src/app/

COPY --from=builder /usr/src/app/build/libs/transactions-lab-1.0-all.jar transactions-lab.jar

# Small heap: this lab runs a few producers and consumers in sequence and holds almost
# nothing, so it does not need the demo's usual allowance.
# -XX:MaxRAMPercentage rather than a fixed -Xmx, so the heap tracks the container's
# memory limit instead of having to be kept in step with it by hand. 75% of the 400M
# this service is given is the 300M an explicit -Xmx used to state. An -Xmx alongside it
# would win and make the percentage dead config, which is what was here before.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"

ENTRYPOINT [ "java", "-jar", "transactions-lab.jar" ]
