# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0


FROM --platform=${BUILDPLATFORM} docker.io/library/gradle:9.6.1-jdk17@sha256:7364ce528f33bb6038672bcef990d524f1ad8fbc292935819c235db886d0fae7 AS builder

WORKDIR /usr/src/app/

COPY ./src/kafka/replication-lab/ ./

RUN gradle bootJar

# -----------------------------------------------------------------------------

FROM eclipse-temurin:17-jre

WORKDIR /usr/src/app/

COPY --from=builder /usr/src/app/build/libs/replication-lab.jar replication-lab.jar

ENV JAVA_TOOL_OPTIONS="-Xmx256m"

ENTRYPOINT [ "java", "-jar", "replication-lab.jar" ]
