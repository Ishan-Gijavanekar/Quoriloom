FROM golang:1.26-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux \
    go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /quoriloom \
    ./cmd/broker

FROM scratch

WORKDIR /app

COPY --from=builder /quoriloom /usr/local/bin/quoriloom
COPY configs/broker.yaml /app/configs/broker.yaml

USER 65532:65532

EXPOSE 7331

ENV QUORILOOM_LISTEN_ADDRESS=0.0.0.0:7331

ENTRYPOINT ["/usr/local/bin/quoriloom"]

CMD ["-config", "/app/configs/broker.yaml"]