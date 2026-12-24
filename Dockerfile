FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /quoriloom ./cmd/broker
RUN mkdir /runtime-data && touch /runtime-data/.keep && chown -R 65532:65532 /runtime-data

FROM scratch
WORKDIR /app
COPY --from=builder /quoriloom /usr/local/bin/quoriloom
COPY configs/broker.yaml /app/configs/broker.yaml
COPY --from=builder --chown=65532:65532 /runtime-data/ /app/data/
USER 65532:65532
EXPOSE 7331
ENV QUORILOOM_LISTEN_ADDRESS=0.0.0.0:7331
ENV QUORILOOM_DATA_DIR=/app/data/broker
ENTRYPOINT ["/usr/local/bin/quoriloom"]
CMD ["-config", "/app/configs/broker.yaml"]
