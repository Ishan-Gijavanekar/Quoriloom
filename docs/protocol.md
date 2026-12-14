# Quoriloom Protocol (QLP)

## Overview

Quoriloom Protocol (QLP) is a lightweight binary application-level protocol designed for communication between Quoriloom brokers and client applications over TCP.

## Protocol Version

Current version: 1

## Transport

- TCP
- Default port: 7331
- Big Endian byte ordering
- Request-response communication
- One outstanding request per SDK connection

## Frame Format

| Field | Offset | Size |
|---|---:|---:|
| Magic Number | 0 | 2 bytes |
| Version | 2 | 1 byte |
| Opcode | 3 | 1 byte |
| Request ID | 4 | 4 bytes |
| Flags | 8 | 2 bytes |
| Reserved | 10 | 2 bytes |
| Payload Length | 12 | 4 bytes |
| Payload | 16 | Variable |
| CRC32 | 16 + payload length | 4 bytes |

## Protocol Rules

- Magic number must be `0x514C`.
- Protocol version must be `1`.
- Request IDs must be non-zero.
- Reserved fields must be zero.
- Client requests must have zero flags.
- Responses must preserve the original opcode and request ID.
- Error responses must contain both response and error flags.
- Payload lengths must not exceed the configured limit.
- The default maximum payload size is 1 MiB.
- The absolute maximum payload size is 16 MiB.
- CRC32 IEEE is calculated over the complete header and payload.
- Invalid framing results in connection termination.

## Operations

| Opcode | Operation | Request Payload | Response Payload |
|---|---|---|---|
| 0x01 | HANDSHAKE | Empty | Maximum payload size as uint32 |
| 0x02 | PING | Empty | UTF-8 PONG |
| 0x03 | ECHO | Arbitrary bytes | Original bytes |
| 0x04 | DISCONNECT | Empty | Empty |

## Connection Lifecycle

1. Establish TCP connection.
2. Send HANDSHAKE request.
3. Receive broker capabilities.
4. Execute supported protocol operations.
5. Send DISCONNECT request.
6. Receive acknowledgement.
7. Terminate TCP connection.

## Error Response Format

Error responses contain a two-byte unsigned error code followed by a UTF-8 error message.

| Error Code | Description |
|---|---|
| 1000 | Unsupported operation |
| 1001 | Handshake required |
| 1002 | Handshake already completed |
| 1003 | Invalid operation payload |
| 1004 | Invalid request (reserved) |
| 1500 | Internal broker error (reserved) |

Operation-level errors do not necessarily terminate the connection. Framing violations and network failures terminate the connection.

## Security Considerations

QLP v1 currently does not provide encryption, authentication or authorization. CRC32 provides accidental corruption detection only.

The broker should remain restricted to trusted local development environments until the security layer is implemented.

## Future Extensions

- Topic management
- Message publishing and fetching
- Consumer subscriptions
- Message acknowledgements
- Consumer group coordination
- Broker metadata discovery
- Compression
- Request multiplexing
- Authentication
- TLS encryption