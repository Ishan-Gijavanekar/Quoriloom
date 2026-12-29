package protocol

type Opcode uint8

const (
	OpHandshake  Opcode = 0x01
	OpPing       Opcode = 0x02
	OpEcho       Opcode = 0x03
	OpDisconnect Opcode = 0x04

	OpCreateTopic Opcode = 0x10
	OpDeleteTopic Opcode = 0x11
	OpListTopics  Opcode = 0x12

	OpPublish   Opcode = 0x20
	OpFetch     Opcode = 0x21
	OpSubscribe Opcode = 0x22

	OpAck  Opcode = 0x30
	OpNack Opcode = 0x31

	OpMetadata Opcode = 0x50
)

func (op Opcode) String() string {
	switch op {
	case OpHandshake:
		return "HANDSHAKE"
	case OpPing:
		return "PING"
	case OpEcho:
		return "ECHO"
	case OpDisconnect:
		return "DISCONNECT"
	case OpCreateTopic:
		return "CREATE_TOPIC"
	case OpDeleteTopic:
		return "DELETE_TOPIC"
	case OpListTopics:
		return "LIST_TOPICS"
	case OpPublish:
		return "PUBLISH"
	case OpFetch:
		return "FETCH"
	case OpSubscribe:
		return "SUBSCRIBE"
	case OpAck:
		return "ACK"
	case OpNack:
		return "NACK"
	case OpMetadata:
		return "METADATA"
	case OpClaim:
		return "CLAIM"
	case OpReadDelivery:
		return "READ_DELIVERY"
	case OpDLQNext:
		return "DLQ_NEXT"
	case OpDLQRead:
		return "DLQ_READ"
	case OpCreatePartitioned:
		return "CREATE_PARTITIONED"
	case OpDescribeTopic:
		return "DESCRIBE_TOPIC"
	case OpPublishPartition:
		return "PUBLISH_PARTITION"
	case OpPartitionOffsets:
		return "PARTITION_OFFSETS"
	case OpPartitionReadAt:
		return "PARTITION_READ_AT"
	case OpPartitionBatch:
		return "PARTITION_BATCH"
	case OpPartitionClaim:
		return "PARTITION_CLAIM"
	case OpPartitionDelivery:
		return "PARTITION_DELIVERY"
	case OpPartitionAck:
		return "PARTITION_ACK"
	case OpPartitionNack:
		return "PARTITION_NACK"
	case OpCommitOffset:
		return "COMMIT_OFFSET"
	case OpPartitionDLQNext:
		return "PARTITION_DLQ_NEXT"
	case OpPartitionDLQRead:
		return "PARTITION_DLQ_READ"
	default:
		return "UNKNOWN"
	}
}
