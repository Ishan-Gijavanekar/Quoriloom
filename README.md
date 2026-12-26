<div align="center">

# Quoriloom

A lightweight message broker built from scratch in Go, designed for reliable asynchronous communication between applications and services.

[![Go](https://img.shields.io/badge/Go-1.24.3%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![Test](https://github.com/Ishan-Gijavanekar/Quoriloom/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/Ishan-Gijavanekar/Quoriloom/actions/workflows/test.yml)
[![License](https://img.shields.io/badge/License-GPL--3.0-blue)](LICENSE)
![Status](https://img.shields.io/badge/Status-In%20Development-orange)

</div>

---

## Overview

Quoriloom is an open-source messaging infrastructure project that implements the core building blocks of a message broker without relying on an external messaging system. It uses a custom binary protocol over TCP, a native Go client SDK, an append-only persistent storage engine, and application-controlled message acknowledgements.

The project explores the engineering principles behind systems such as RabbitMQ and Apache Kafka, including protocol design, concurrent networking, storage durability, delivery semantics, and eventually distributed coordination.

The current implementation is a **single-broker, single-log-per-topic system through Phase 5**. Topic partitioning, consumer groups, and multi-broker replication are subsequent development milestones, not capabilities of the current default branch.

## Features

| Area | Current implementation |
| --- | --- |
| Networking | Concurrent TCP connections, connection limits, request deadlines, structured logging, graceful shutdown |
| Protocol | Quoriloom Protocol (QLP v1), binary framing, request IDs, CRC32 integrity checks, structured errors |
| Topic management | Create, delete, and paginated topic listing |
| Publishing | Binary message bodies, optional keys and headers, unique message IDs, topic-local sequence numbers |
| Persistence | Append-only segmented logs, sparse offset indexes, restart recovery, sync and async publishing modes |
| Consumption | Pull-based delivery with explicit acknowledgements and diagnostic reads |
| Reliability | NACK, redelivery, visibility deadlines, ownership tokens, retry backoff and jitter |
| Failure handling | Persistent dead-letter queues, deterministic transfer IDs, resumable terminal transfers |
| Resource management | Topic and broker quotas, in-flight delivery credits, retention, filesystem free-space safeguards |
| Developer tooling | Go SDK, six CLI entry points, Docker Compose, automated tests and benchmarks |

## Architecture

```mermaid
flowchart LR
    P[Producer / Go SDK] -->|QLP over TCP| S[TCP server]
    C[Consumer / Go SDK] <-->|Claim, read, ACK, NACK| S
    I[Inspector / DLQ CLI] <-->|Queries| S
    S --> B[Broker and topic registry]
    B --> L[(Segmented commit logs)]
    B --> D[(Persistent delivery state)]
    D --> R[Retry and visibility handling]
    R -->|Attempts exhausted| Q[(Dead-letter storage)]
    R -->|Retry eligible| D
    L --> X[Sparse offset indexes]
```

Each topic owns an independent source log, a delivery cursor, and a dead-letter store. The broker coordinates storage and delivery state through synchronized operations. Clients communicate using QLP rather than HTTP, and the current SDK serializes requests on each connection.

### Message lifecycle

```mermaid
flowchart TD
    A[Publish] --> B[Append record to source log]
    B --> C[Pending]
    C --> D[Claim and read delivery]
    D --> E{Consumer outcome}
    E -->|ACK| F[Persist cursor advance]
    E -->|NACK, timeout or lost connection| G{Attempts exhausted?}
    G -->|No| H[Persist delayed retry]
    H --> C
    G -->|Yes| J[Persist dead-letter intent]
    J --> K[Write DLQ record]
    K --> F
```

The intended delivery model is **at-least-once processing within the configured retry and retention policy**. An application acknowledges a message after successful processing; failed or abandoned deliveries may be attempted again. An exhausted delivery is routed to the DLQ. Applications must use message IDs or business identifiers to make side effects idempotent.

A producer receipt in synchronous mode represents a synced append. In asynchronous mode, recently accepted but unsynced records may be lost if the broker or host crashes. Neither mode provides distributed durability or exactly-once processing.

## Technology stack

| Component | Technology |
| --- | --- |
| Primary language | Go (minimum 1.24.3, as declared in `go.mod`) |
| Transport | TCP using Go's standard networking library |
| Application protocol | QLP v1, custom big-endian binary protocol |
| Storage | Native filesystem, segmented commit logs and sparse indexes |
| Integrity | CRC32 for frames and storage records; deterministic SHA-256 DLQ transfer identifiers |
| Configuration | YAML, using `go.yaml.in/yaml/v3` |
| Logging | Go `log/slog` |
| Deployment | Docker, Docker Compose; multi-stage Go 1.26 Alpine build and non-root scratch image |
| Testing and CI | Go testing, race detector, fuzzing, benchmarks, GitHub Actions |

## Repository structure

```text
Quoriloom/
├── .github/
│   └── workflows/
│       └── test.yml
├── cmd/
│   ├── broker/             # Broker executable
│   ├── client/             # QLP connectivity test
│   ├── producer/           # Publish messages
│   ├── consumer/           # Claim, acknowledge or reject messages
│   ├── inspect/            # Offset and retained-record inspection
│   └── dlq/                # Dead-letter inspection
├── configs/
│   └── broker.yaml
├── docs/
│   └── protocol.md         # QLP foundation specification
├── internal/
│   ├── broker/            # Topic registry, publishing and delivery engine
│   ├── config/            # Configuration parsing and validation
│   ├── delivary/          # Persisted delivery state and options
│   ├── dlq/               # Dead-letter persistence
│   ├── logger/            # Structured logging
│   ├── message/           # Message models
│   ├── queue/             # Queue abstractions
│   ├── record/            # Record serialization
│   ├── retry/             # Retry policy
│   ├── server/            # TCP server and protocol handlers
│   ├── storage/
│   │   ├── commitlog/     # Append-only segmented storage
│   │   ├── index/         # Sparse offset index
│   │   ├── metadata/      # Durable metadata and filesystem locking
│   │   └── record/        # Storage record utilities
│   └── topic/             # Topic abstractions
├── pkg/
│   ├── client/            # Go client SDK
│   └── protocol/          # QLP framing, opcodes and payload encoding
├── Dockerfile
├── docker-compose.yml
├── MAKEFILE
├── go.mod
├── go.sum
├── LICENSE
└── README.md
```

The package name `delivary` reflects the current source tree. It is not a separate protocol or subsystem.

## Getting started

### Prerequisites

- Go 1.24.3 or newer.
- Git.
- Linux for the persistent broker, or WSL2 on Windows. Native non-Linux persistent storage is currently unsupported.
- Docker and Docker Compose, optional.

Clone the repository and download dependencies:

```bash
git clone https://github.com/Ishan-Gijavanekar/Quoriloom.git
cd Quoriloom
go mod download
```

### Configuration compatibility

> [!IMPORTANT]
> The current configuration loader uses strict YAML decoding, but several struct tags are misspelled relative to the checked-in `configs/broker.yaml`. The full configuration will fail to load until those tags are aligned. See [Configuration corrections](#configuration-corrections) before using the full configuration or Docker Compose.

To start the current checkout locally without changing the Go source, use a minimal configuration that relies on the built-in messaging, storage, and delivery defaults. Run these commands in Linux or WSL2:

```bash
cat > configs/broker.local.yaml <<'YAML'
broker:
  id: broker-1

server:
  address: "127.0.0.1:7331"
  max_connections: 1000
  max_payload_bytes: 1048576
  read_timeout_seconds: 90
  write_timeout_seconds: 10

logging:
  level: info
  format: text
YAML

go run ./cmd/broker -config configs/broker.local.yaml
```

The broker listens on `127.0.0.1:7331` and uses the local `data` directory by default. This minimal file uses code defaults, which differ slightly from the intended values in the full configuration.

After applying the configuration corrections, the normal startup command is:

```bash
go run ./cmd/broker -config configs/broker.yaml
```

In a second terminal, verify the handshake, PING/PONG, and echo operation:

```bash
go run ./cmd/client -address 127.0.0.1:7331 -message "Hello, Quoriloom"
```

### Build a standalone broker

```bash
mkdir -p bin
go build -o bin/quoriloom ./cmd/broker
./bin/quoriloom -config configs/broker.local.yaml
```

Use `configs/broker.yaml` instead once its decoder tags are corrected.

### Run with Docker Compose

After applying [Configuration corrections](#configuration-corrections):

```bash
docker compose up -d --build
docker compose logs -f broker
```

The Compose configuration exposes the TCP port only on the host loopback interface and mounts a named volume for persistent broker data.

```bash
docker compose ps
docker compose down
```

The named volume survives a normal shutdown. Do not add `-v` to `docker compose down` unless you intentionally want to remove the stored messages and metadata.

## Usage

All examples below use the default broker address. Use `-address` to target a different broker. The producer CLI creates its target topic automatically if it does not already exist.

### Publish a message

```bash
go run ./cmd/producer -topic orders -message "order-created"
```

Publish with a key or a binary payload:

```bash
go run ./cmd/producer -topic orders -key "customer-42" -message "order-paid"
go run ./cmd/producer -topic orders -base64 AP8q
```

Keys are stored with messages; they do not currently select a partition.

### Consume and acknowledge

```bash
go run ./cmd/consumer -topic orders -mode ack
```

The consumer claims one eligible message, reads its contents, prints the offset, attempt and Base64-encoded body, and acknowledges it. This command is an example consumer; a real application must complete its processing before sending ACK.

### Negative acknowledgement and retry

```bash
go run ./cmd/producer -topic retry-demo -message "retry this order"
go run ./cmd/consumer -topic retry-demo -mode nack
sleep 2
go run ./cmd/consumer -topic retry-demo -mode ack
```

If the retry is eligible, the second consumer receives the same source offset with a new delivery attempt. If it is not yet eligible, wait and try again. Closing a consumer without an acknowledgement also causes redelivery:

```bash
go run ./cmd/producer -topic recovery-demo -message "recover this message"
go run ./cmd/consumer -topic recovery-demo -mode abandon
```

### Inspect offsets and stored messages

```bash
go run ./cmd/inspect -topic orders
go run ./cmd/inspect -topic orders -read -offset 0
```

The inspection command reports:

| Field | Meaning |
| --- | --- |
| `start` | Earliest retained source offset |
| `end` | Exclusive log end; next append offset |
| `cursor` | Next contiguous unresolved source offset |
| `pending` | `end - cursor` |

Reading a retained offset is diagnostic only and does not acknowledge the message or advance the delivery cursor. An offset removed by retention is no longer readable.

### Inspect a dead-letter queue

With three attempts configured, repeatedly NACK a fresh message, allowing the retry delay between claims:

```bash
go run ./cmd/producer -topic poison-demo -message "invalid order"
go run ./cmd/consumer -topic poison-demo -mode nack
sleep 2
go run ./cmd/consumer -topic poison-demo -mode nack
sleep 3
go run ./cmd/consumer -topic poison-demo -mode nack
```

Once the terminal transfer has been completed by the broker, inspect it:

```bash
go run ./cmd/dlq -topic poison-demo -start 0 -limit 20 -body
```

If no entry appears yet, wait for the next maintenance cycle and repeat the inspection. The current background maintenance runs at the storage maintenance interval (30 seconds in the bundled configuration). The DLQ CLI is read-only and does not replay or remove failed messages.

### Command reference

| Command | Purpose | Important flags |
| --- | --- | --- |
| `./cmd/broker` | Start the broker | `-config` |
| `./cmd/client` | Test connectivity | `-address`, `-message`, `-timeout` |
| `./cmd/producer` | Publish a message | `-topic`, `-message`, `-key`, `-base64` |
| `./cmd/consumer` | Process one eligible delivery | `-topic`, `-mode ack\|nack\|abandon` |
| `./cmd/inspect` | Inspect offsets and retained records | `-topic`, `-read`, `-offset` |
| `./cmd/dlq` | Inspect dead-letter entries | `-topic`, `-start`, `-limit`, `-body` |

Run each command using `go run`. Every client command accepts `-address`.

## Go client SDK

The SDK is provided by the [pkg/client](pkg/client) package. The public API in the current repository includes:

| Operation | SDK method |
| --- | --- |
| Connection management | `Dial`, `Ping`, `Echo`, `Disconnect`, `Close` |
| Topic management | `CreateTopic`, `DeleteTopic`, `ListTopic` |
| Publishing | `Publish` |
| Reliable consumption | `Recceive`, `Ack`, `Nack` |
| Diagnostics | `Offsets`, `ReadAt` |
| Dead-letter inspection | `DLQNext`, `DLQRead` |

The spelling of `Recceive` and `ListTopic` matches the actual SDK exports. The legacy `Fetch` method still exists, but the server rejects auto-acknowledging FETCH with error code 1300. Use the explicit claim/read/acknowledgement workflow instead.

### Example

The following example creates a topic, publishes a message, receives an eligible delivery, and acknowledges it. Run it against a development broker with the configuration described above.

```go
package main

import (
    "errors"
    "fmt"
    "log"
    "time"

    "github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
    "github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func main() {
    if err := run(); err != nil {
        log.Fatal(err)
    }
}

func run() error {
    c, err := client.Dial("127.0.0.1:7331", 5*time.Second)
    if err != nil {
        return err
    }
    defer c.Close()

    const topic = "sdk-demo"

    if err := c.CreateTopic(topic); err != nil {
        var remote *protocol.RemoteError
        if !errors.As(err, &remote) ||
            remote.Code != protocol.CodeTopicExsists {
            return err
        }
    }

    receipt, err := c.Publish(topic, protocol.MessageData{
        Key:  []byte("customer-42"),
        Body: []byte("order-created"),
        Headers: []protocol.Header{
            {Name: "content-type", Value: []byte("text/plain")},
        },
    })
    if err != nil {
        return err
    }
    fmt.Printf("Published offset=%d id=%x\n",
        receipt.Sequence, receipt.ID)

    delivery, err := c.Recceive(topic)
    if err != nil {
        return err
    }
    if delivery == nil {
        return nil
    }

    // Replace printing with the application's idempotent processing.
    fmt.Printf("Received: %s\n", delivery.Message.Data.Body)

    // Acknowledge only after successful processing on this connection.
    return c.Ack(delivery.Ref)
}
```

If a topic already has unresolved work, the received record can be an earlier message rather than the record just published. For a processing failure, call `c.Nack(delivery.Ref, "processing failed")` instead. Failure reasons are limited to 96 UTF-8 bytes; avoid including credentials or sensitive payload contents.

## Quoriloom Protocol (QLP)

QLP is a versioned binary application protocol designed for request-response communication over TCP.

- Protocol version: **1**.
- Magic number: `0x514C`.
- Byte order: big-endian.
- Default maximum frame payload: 1 MiB.
- Absolute payload limit: 16 MiB.
- Fixed 16-byte header and 4-byte CRC32 trailer.

### Frame layout

| Field | Offset | Size |
| --- | ---: | ---: |
| Magic number | 0 | 2 bytes |
| Version | 2 | 1 byte |
| Opcode | 3 | 1 byte |
| Request ID | 4 | 4 bytes |
| Flags | 8 | 2 bytes |
| Reserved | 10 | 2 bytes |
| Payload length | 12 | 4 bytes |
| Payload | 16 | Variable |
| CRC32 | 16 + payload length | 4 bytes |

### Supported operations

| Opcode | Operation | Description |
| --- | --- | --- |
| `0x01` | HANDSHAKE | Initialize a client session |
| `0x02` | PING | Check connectivity |
| `0x03` | ECHO | Echo raw payload bytes |
| `0x04` | DISCONNECT | Close the client session |
| `0x10` | CREATE_TOPIC | Create a topic |
| `0x11` | DELETE_TOPIC | Delete an eligible empty topic |
| `0x12` | LIST_TOPICS | Paginate topic names |
| `0x20` | PUBLISH | Append a message and return its receipt |
| `0x23` | READ_AT | Read a retained source record |
| `0x24` | OFFSETS | Query source log bounds and committed cursor |
| `0x25` | CLAIM | Acquire a delivery lease |
| `0x26` | READ_DELIVERY | Read the leased message |
| `0x27` | DLQ_NEXT | Inspect the next completed dead letter |
| `0x28` | DLQ_READ | Read the original dead-letter message |
| `0x30` | ACK | Acknowledge successful processing |
| `0x31` | NACK | Reject a delivery and schedule failure handling |

FETCH (`0x21`) is intentionally rejected for normal consumption. Subscription, group coordination, explicit group offset commits and metadata opcodes are reserved or planned, not implemented broker operations.

QLP errors include a numerical code and UTF-8 message. Codes in the 1000 range cover protocol and validation failures; 1100 addresses topic and capacity errors, 1200 covers storage errors, and 1300 covers delivery and DLQ errors.

See [the QLP foundation specification](docs/protocol.md) and [the current opcode definitions](pkg/protocol/opcode.go) for details. The older protocol document describes the initial framing and handshake operations; the table above reflects the current handlers.

## Persistence and delivery

### Storage layout

Each topic's directory name is derived from its UTF-8 name using hexadecimal encoding. For example, the topic `orders` is stored as `t-6f7264657273`.

```text
data/
├── .lock
└── t-6f7264657273/
    ├── 00000000000000000000.log
    ├── 00000000000000000100.log
    ├── delivary.meta
    └── dlq/
        └── 00000000000000000042.dlq
```

Segment names represent their base offsets. Sparse indexes are rebuilt from the records during recovery. The broker checks record integrity, repairs an incomplete tail of the active segment where possible, and fails recovery on invalid data rather than silently accepting corruption.

Delivery metadata persists the next unresolved offset, attempt count, current lease token and owner, retry due time, and latest acknowledgement receipt. Phase 4 cursor metadata can be migrated into the Phase 5 delivery state. The current filename is spelled `delivary.meta` in the code; do not rename it manually.

### Delivery guarantees and constraints

- A topic has one active delivery at a time. An unresolved head record blocks later records in the same topic.
- ACK/NACK uses a token linked to the connection that owns the lease.
- Visibility timeout, disconnection, and restart of an abandoned lease can produce a retry.
- The most recent matching ACK receipt supports idempotent duplicate acknowledgement.
- A terminal DLQ transfer is designed to persist its intent and original message before advancing the source cursor.
- Retention targets apply only to eligible consumed segments; unresolved messages are protected by the cursor.
- Source-log and DLQ byte limits are separate. A full DLQ or low disk can block source progress rather than intentionally drop a failed message.

These are implementation goals and mechanics of the current development broker, not a production SLA. Maintain backups and validate recovery before using it for important data.

## Configuration

The intended configuration is defined in [configs/broker.yaml](configs/broker.yaml). The following tables show the shipped YAML values; apply the corrections below so the values can be loaded.

### Server and messaging

| Setting | Shipped value |
| --- | --- |
| Broker ID | `broker-1` |
| Listen address | `127.0.0.1:7331` |
| Maximum connections | 1,000 |
| Maximum frame payload | 1 MiB |
| Read / write timeout | 90 s / 10 s |
| Log level / format | info / text |
| Maximum topics | 128 |
| Maximum pending messages per topic | 10,000 |
| Maximum retained source bytes per topic | 16 MiB |
| Maximum retained source bytes overall | 128 MiB |

### Storage

| YAML key | Shipped value | Purpose |
| --- | --- | --- |
| `directory` | `data` | Persistent data directory |
| `sync_mode` | `sync` | Sync append or async publishing |
| `segment_bytes` | 4 MiB | Segment rotation threshold |
| `index_stride` | 64 | Sparse index sampling interval |
| `retention_seconds` | 86,400 | Retention age target |
| `retention_bytes` | 8 MiB | Retained log size target per topic |
| `min_free_bytes` | 64 MiB | Minimum filesystem free-space reserve |
| `maintenance_seconds` | 30 | Background maintenance interval |

### Delivery

| YAML key | Shipped value | Purpose |
| --- | --- | --- |
| `visibility_ms` | 30,000 | Delivery lease deadline |
| `max_in_flight` | 128 | Broker-wide in-flight limit |
| `max_per_connection` | 8 | In-flight limit per connection |
| `scan_interval_ms` | 1,000 | Intended delivery scan interval (not yet wired to the ticker) |
| `max_attempts` | 3 | Total claim attempts, including the first |
| `retry_base_ms` | 1,000 | Initial retry delay |
| `retry_max_ms` | 30,000 | Maximum retry delay |
| `jitter_pct` | 20 | Retry jitter percentage |
| `max_dlq_bytes_per_topic` | 16 MiB | Retained dead-letter bytes per topic |
| `max_dlq_total_bytes` | 128 MiB | Retained dead-letter bytes overall |

### Environment variables

Environment overrides are applied after YAML decoding.

| Variable | Purpose |
| --- | --- |
| `QUORILOOM_LISTEN_ADDRESS` | Override the TCP listen address |
| `QUORILOOM_DATA_DIR` | Override the persistent storage directory |

For example, run a separate development instance with a fresh data directory:

```bash
QUORILOOM_DATA_DIR=data-test QUORILOOM_LISTEN_ADDRESS=127.0.0.1:7332 \
  go run ./cmd/broker -config configs/broker.local.yaml
```

Only one broker process may own a data directory at a time.

### Configuration corrections

The following small source corrections are required for strict decoding of the checked-in YAML. Keep the existing Go identifiers for now if avoiding a package-wide refactor; correct the tags to match the YAML.

| File | Current tag or field | Correct value |
| --- | --- | --- |
| [internal/config/config.go](internal/config/config.go) | `yaml:"stotage"` | `yaml:"storage"` |
| [internal/config/config.go](internal/config/config.go) | `yaml:"delivary"` | `yaml:"delivery"` |
| [internal/config/storage.go](internal/config/storage.go) | unexported `retentionBytes` | Export as `RetentionBytes` and update its reference in Options |
| [internal/config/storage.go](internal/config/storage.go) | `yaml:"maintainance_seconds"` | `yaml:"maintenance_seconds"` |
| [internal/config/delivary.go](internal/config/delivary.go) | `yaml:"visiblity_ms"` | `yaml:"visibility_ms"` |
| [internal/config/delivary.go](internal/config/delivary.go) | `yaml:"max_dlq_byter_per_topic"` | `yaml:"max_dlq_bytes_per_topic"` |

In addition:

- Initialize `RetryMaxMS` in `DefaultDelivaryConfig` from `o.Retry.Max.Milliseconds()`, not `o.Retry.Base.Milliseconds()`, to align omitted settings with the policy default.
- Add a configuration test loading the actual checked-in broker YAML. The current config tests use small fixture files, so successful tests do not by themselves verify the full YAML.

After applying those changes, run the tests and start the broker with `configs/broker.yaml`. The minimal local configuration above is available until then. Keep this local override out of version control.

## Testing and development

Tests include protocol framing and malformed payloads, client/server integration, segmented-log recovery, locking, retention, acknowledgement ownership, retries and terminal DLQ transfers.

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

Run focused suites:

```bash
go test -v ./pkg/protocol/...
go test -v ./pkg/client/...
go test -v ./internal/server/...
go test -v ./internal/broker/...
go test -v ./internal/storage/...
go test -v ./internal/retry/...
```

Fuzz protocol frame decoding and run bounded storage benchmarks:

```bash
go test -run '^$' -fuzz=FuzzReadFrame -fuzztime=30s ./pkg/protocol
go test -run '^$' -bench 'BenchmarkSyncPublish|BenchmarkIndexedRead' \
  -benchtime=100x -benchmem ./internal/broker
```

The repository also provides Make targets. Because the existing filename is uppercase `MAKEFILE`, specify it explicitly:

```bash
make -f MAKEFILE check
make -f MAKEFILE fuzz
```

The [Test workflow](.github/workflows/test.yml) runs on pushes and pull requests using Ubuntu and the Go version specified in `go.mod`. It executes the standard test suite and race detector. Benchmark results depend on the host and filesystem; no production throughput numbers are claimed here.

## Development roadmap

| Phase | Implementation milestone | Status |
| --- | --- | --- |
| 1 | Project foundation and TCP networking | Implemented |
| 2 | Custom binary protocol and Go SDK | Implemented |
| 3 | Topics, producers and consumers | Implemented |
| 4 | Persistent commit logs and storage recovery | Implemented |
| 5 | Manual acknowledgement, retries and dead-letter queues | Implemented; development hardening ongoing |
| 6 | Topic partitioning and partition-local offsets | Next |
| 7 | Consumer groups and rebalancing | Planned |
| 8+ | Distributed coordination, replication, security, observability and production hardening | Planned |

### Current limitations

- One broker and one logical delivery scope per topic; no partitions, consumer groups or replication yet.
- No TLS, authentication or authorization. Restrict the broker to trusted development environments; do not expose it publicly.
- No exactly-once guarantee, visibility extension, or automatic dead-letter replay/purge.
- Retention and delivery scheduling share the storage maintenance ticker; the independent delivery scan interval is not yet applied.
- The READ_DELIVERY handler currently shadows its outer error variable; propagate the read error to the outer handler so rejected reads produce the correct structured error response.
- The producer CLI currently returns nil after a failed Dial; verify connectivity and the publish receipt rather than relying only on its exit code.
- Minor SDK spelling inconsistencies and the configuration mismatch documented above remain in the current branch.

## Contributing

Contributions and technical feedback are welcome. For changes, create a feature branch, keep Go code formatted with `gofmt`, add tests for new behavior, run the test suite and race detector on Linux, and submit a focused pull request.

## License

Quoriloom is licensed under the GNU General Public License v3.0. See the [LICENSE](LICENSE) file for the complete license text.

---

Developed by [Ishan Gijavanekar](https://github.com/Ishan-Gijavanekar).
