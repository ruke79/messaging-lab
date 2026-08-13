# SPDX-License-Identifier: Apache-2.0

FROM --platform=${BUILDPLATFORM} docker.io/library/golang:1.24-bookworm AS builder

WORKDIR /usr/src/app/

COPY ./src/producer/go.mod go.mod
COPY ./src/producer/go.sum go.sum
RUN go mod download

COPY ./src/producer/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags "-s -w" -o producer .

# -----------------------------------------------------------------------------

FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /usr/src/app/
COPY --from=builder /usr/src/app/producer ./

EXPOSE ${PRODUCER_PORT}
ENTRYPOINT [ "./producer" ]
