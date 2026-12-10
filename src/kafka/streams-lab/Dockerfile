# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0


FROM --platform=${BUILDPLATFORM} docker.io/library/gradle:9.6.1-jdk17@sha256:7364ce528f33bb6038672bcef990d524f1ad8fbc292935819c235db886d0fae7 AS builder

WORKDIR /usr/src/app/

COPY ./src/kafka/streams-lab/ ./
COPY ./pb/ ./src/main/proto/

RUN gradle shadowJar

# -----------------------------------------------------------------------------

# Not an Alpine base. Every stateful exercise materializes a RocksDB store, and the
# rocksdbjni native library needs libstdc++.so.6, which a musl image does not have; the
# failure is an UnsatisfiedLinkError at store initialization and not at build time, so
# the stateless exercise runs happily on Alpine and every other one dies. A shell is
# useful here anyway: chapter 6 asks you to look at the state directory.
FROM eclipse-temurin:17-jre

WORKDIR /usr/src/app/

COPY --from=builder /usr/src/app/build/libs/streams-lab-1.0-all.jar streams-lab.jar

ENV JAVA_TOOL_OPTIONS="-Xmx300m"

ENTRYPOINT [ "java", "-jar", "streams-lab.jar" ]
