<div align="center">

# Quoriloom

**Distributed Messaging. Engineered for Reliability.**

A lightweight, distributed message broker built from scratch in Go.

![Go](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Supported-2496ED?logo=docker&logoColor=white)
![Status](https://img.shields.io/badge/Status-In%20Development-orange)

</div>

---

## Overview

Quoriloom is a lightweight, high-performance distributed message broker designed for reliable and scalable asynchronous communication between applications and distributed services.

The project focuses on implementing core messaging infrastructure from scratch, including custom TCP networking, binary protocol communication, persistent message storage, consumer groups, partitioning, replication and fault-tolerant message delivery.

## Architecture

Quoriloom follows a modular architecture with independently maintained networking, protocol, storage, messaging and cluster coordination components.

## Current Features

- Concurrent TCP server
- Configurable connection limits
- Client lifecycle management
- YAML-based configuration
- Structured logging
- Controlled shutdown
- TCP test client
- Automated testing
- Docker-based deployment

## Planned Features

- Custom binary communication protocol
- Topics and queues
- Producer and consumer APIs
- Append-only persistent storage engine
- Message acknowledgements
- Retry policies and dead-letter queues
- Consumer groups and offset management
- Topic partitioning
- Distributed cluster coordination
- Leader-follower replication
- Authentication and authorization
- Client SDKs
- Monitoring and administration dashboard

## Getting Started

### Prerequisites

- Go 1.26 or later
- Git
- Docker and Docker Compose (optional)

### Run Locally

```bash
go mod tidy
go run ./cmd/broker
```

### Test Connectivity

```bash
go run ./cmd/client
```

### Run with Docker

```bash
docker compose up -d --build
```

### Run Tests

```bash
go test ./...
```

## Project Status

Quoriloom is currently under active development. The project is being implemented incrementally, beginning with the networking foundation and progressing toward a fully distributed messaging platform.