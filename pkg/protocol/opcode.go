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

	OpJoinGroup    Opcode = 0x40
	OpLeaveGroup   Opcode = 0x41
	OpCommitOffset Opcode = 0x42
	OpHeartbeat    Opcode = 0x43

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
	case OpJoinGroup:
		return "JOIN_GROUP"
	case OpLeaveGroup:
		return "LEAVE_GROUP"
	case OpCommitOffset:
		return "COMMIT_OFFSET"
	case OpHeartbeat:
		return "HEARTBEAT"
	case OpMetadata:
		return "METADATA"
	case OpClaim:
		return "CLAIM"
	case OpReadDelivary:
		return "READ_DELIVERY"
	case OpDLQNext:
		return "DLQ_NEXT"
	case OpDLQRead:
		return "DLQ_READ"
	default:
		return "UNKNOWN"
	}
}
