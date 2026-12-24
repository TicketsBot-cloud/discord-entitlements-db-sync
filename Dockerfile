# Build container
FROM golang:1.26 AS builder

RUN go version

COPY . /go/src/github.com/TicketsBot-cloud/discord-entitlements-db-sync
WORKDIR /go/src/github.com/TicketsBot-cloud/discord-entitlements-db-sync

RUN git submodule update --init --recursive --remote

RUN set -eux && \
    go mod download && \
    go mod verify

RUN GOOS=linux GOARCH=amd64 \
    go build \
    -trimpath \
    -o main cmd/discord-entitlements-db-sync/main.go

# Prod container
FROM debian:trixie-slim

RUN apt-get update && \
    apt-get upgrade -y && \
    rm -rf /var/lib/apt/lists/* && \
    useradd -m -u 1000 container

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /go/src/github.com/TicketsBot-cloud/discord-entitlements-db-sync/main /srv/discord-entitlements-db-sync/main

USER 1000
WORKDIR /srv/discord-entitlements-db-sync

CMD ["/srv/discord-entitlements-db-sync/main"]
