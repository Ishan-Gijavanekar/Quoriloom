package protocol

import (
	"encoding/binary"
	"math"
)

const (
	OpCreatePartitioned Opcode = 0x40
	OpDescribeTopic     Opcode = 0x41
	OpPublishPartition  Opcode = 0x42
	OpPartitionOffsets  Opcode = 0x43
	OpPartitionReadAt   Opcode = 0x44
	OpPartitionBatch    Opcode = 0x45
	OpPartitionClaim    Opcode = 0x46
	OpPartitionDelivery Opcode = 0x47
	OpPartitionAck      Opcode = 0x48
	OpPartitionNack     Opcode = 0x49
	OpCommitOffset      Opcode = 0x4a
	OpPartitionDLQNext  Opcode = 0x4b
	OpPartitionDLQRead  Opcode = 0x4c

	CodeInvalidPartition  ErrorCode = 1400
	CodePartitionRequired ErrorCode = 1401
	CodePartitionLimit    ErrorCode = 1402
	CodeInvalidCommit     ErrorCode = 1403
	CodeBatchTooSmall     ErrorCode = 1404

	AutoPartition uint32 = math.MaxUint32
	MaxBatchCount uint32 = 128
)

type PartitionReceipt struct {
	Partition uint32
	Receipt   Receipt
}

type PartitionRef struct {
	Partition uint32
	Ref       DeliveryRef
}

type CommitRequest struct {
	Partition uint32
	Topic     string
	Next      uint64
	Token     DeliveryToken
}

type BatchRequest struct {
	Partition uint32
	Topic     string
	Offset    uint64
	Limit     uint16
}

func PrefixPartition(id uint32, payload []byte) []byte {
	return append(binary.BigEndian.AppendUint32(nil, id), payload...)
}

func SplitPartition(b []byte) (uint32, []byte, error) {
	if len(b) < 4 {
		return 0, nil, ErrInvalidMessagingPayload
	}
	return binary.BigEndian.Uint32(b[:4]), b[4:], nil
}

func EncodePartitionReceipt(r PartitionReceipt) []byte {
	return PrefixPartition(r.Partition, EncodeReceipt(r.Receipt))
}

func DecodePartitionReceipt(b []byte) (PartitionReceipt, error) {
	id, rest, err := SplitPartition(b)
	if err != nil || id == AutoPartition {
		return PartitionReceipt{}, ErrInvalidMessagingPayload
	}
	receipt, err := DecodeReceipt(rest)
	return PartitionReceipt{
		Partition: id,
		Receipt:   receipt,
	}, err
}

func EncodeCommit(r CommitRequest) ([]byte, error) {
	b, err := EncodeReadAt(r.Topic, r.Next)
	if err != nil {
		return nil, err
	}
	b = append(b, r.Token[:]...)
	return PrefixPartition(r.Partition, b), nil
}

func DecodeCommit(b []byte) (CommitRequest, error) {
	id, rest, err := SplitPartition(b)
	if err != nil || len(rest) < 16 {
		return CommitRequest{}, ErrInvalidMessagingPayload
	}
	n := len(rest) - 16
	topic, next, err := DecodeReadAt(rest[:n])
	if err != nil {
		return CommitRequest{}, err
	}
	r := CommitRequest{
		Partition: id,
		Topic:     topic,
		Next:      next,
	}
	copy(r.Token[:], rest[n:])
	return r, nil
}

func EncodeBatchRequest(r BatchRequest) ([]byte, error) {
	if r.Limit == 0 || r.Limit > uint16(MaxBatchCount) {
		return nil, ErrInvalidMessagingPayload
	}
	b, err := EncodeReadAt(r.Topic, r.Offset)
	if err != nil {
		return nil, err
	}
	b = binary.BigEndian.AppendUint16(b, r.Limit)
	return PrefixPartition(r.Partition, b), nil
}

func DecodeBatchRequest(b []byte) (BatchRequest, error) {
	id, rest, err := SplitPartition(b)
	if err != nil || len(rest) < 2 {
		return BatchRequest{}, ErrInvalidMessagingPayload
	}
	n := len(rest) - 2
	limit := binary.BigEndian.Uint16(rest[n:])
	topic, offset, err := DecodeReadAt(rest[:n])
	if err != nil || limit == 0 || limit > uint16(MaxBatchCount) {
		return BatchRequest{}, ErrInvalidMessagingPayload
	}
	return BatchRequest{id, topic, offset, limit}, nil
}

func DecodeBatch(b []byte) ([]*Message, error) {
	if len(b) < 2 {
		return nil, ErrInvalidMessagingPayload
	}
	count := binary.BigEndian.Uint16(b[:2])
	if count > uint16(MaxBatchCount) {
		return nil, ErrInvalidMessagingPayload
	}
	b = b[2:]
	result := make([]*Message, 0, count)
	for i := uint16(0); i < count; i++ {
		if len(b) < 4 {
			return nil, ErrInvalidMessagingPayload
		}
		n := uint64(binary.BigEndian.Uint32(b[:4]))
		b = b[4:]
		if n > uint64(len(b)) {
			return nil, ErrInvalidMessagingPayload
		}
		m, err := DecodeFetch(b[:int(n)])
		if err != nil || m == nil {
			return nil, ErrInvalidMessagingPayload
		}
		if i > 0 {
			previous := result[len(result)-1].Receipt.Sequence
			if previous == math.MaxUint64 || m.Receipt.Sequence != previous+1 {
				return nil, ErrInvalidMessagingPayload
			}
		}
		result = append(result, m)
		b = b[int(n):]
	}
	if len(b) != 0 {
		return nil, ErrInvalidMessagingPayload
	}
	return result, nil
}
