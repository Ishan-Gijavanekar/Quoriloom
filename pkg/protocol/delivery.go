package protocol

import (
	"encoding/binary"
	"unicode/utf8"
)

const (
	OpClaim               Opcode    = 0x25
	OpReadDelivery        Opcode    = 0x26
	OpDLQNext             Opcode    = 0x27
	OpDLQRead             Opcode    = 0x28
	CodeManualAckRequired ErrorCode = 1300
	CodeStaleDelivery     ErrorCode = 1301
	CodeDeliveryCredit    ErrorCode = 1302
	CodeDLQFull           ErrorCode = 1303
	CodeDLQNotFound       ErrorCode = 1304

	MaxFailureReason = 96
)

type DeliveryToken [16]byte

type Lease struct {
	Offset     uint64
	Token      DeliveryToken
	Attempt    uint32
	DeadlineNS int64
}

type DeliveryRef struct {
	Topic  string
	Offset uint64
	Token  DeliveryToken
}

type DeadLetterInfo struct {
	Offset     uint64
	MessageID  [16]byte
	Attempts   uint32
	FailedNS   int64
	TransferID [32]byte
	Reason     string
}

func ValidFailureReason(s string) bool {
	return len(s) <= MaxFailureReason && utf8.ValidString(s)
}

func EncodeLease(l *Lease) []byte {
	if l == nil {
		return []byte{0}
	}
	b := binary.BigEndian.AppendUint64([]byte{1}, l.Offset)
	b = append(b, l.Token[:]...)
	b = binary.BigEndian.AppendUint32(b, l.Attempt)
	return binary.BigEndian.AppendUint64(b, uint64(l.DeadlineNS))
}

func DecodeLease(b []byte) (*Lease, error) {
	if len(b) == 1 && b[0] == 0 {
		return nil, nil
	}
	if len(b) != 37 || b[0] != 1 {
		return nil, ErrInvalidMessagingPayload
	}

	l := &Lease{
		Offset:     binary.BigEndian.Uint64(b[1:9]),
		Attempt:    binary.BigEndian.Uint32(b[25:29]),
		DeadlineNS: int64(binary.BigEndian.Uint64(b[29:37])),
	}
	copy(l.Token[:], b[9:25])

	if l.Token == (DeliveryToken{}) || l.Attempt == 0 || l.DeadlineNS <= 0 {
		return nil, ErrInvalidMessagingPayload
	}
	return l, nil
}

func EncodeDeliveryRef(r DeliveryRef) ([]byte, error) {
	b, err := EncodeTopic(r.Topic)
	if err != nil {
		return nil, err
	}
	if r.Token == (DeliveryToken{}) {
		return nil, ErrInvalidMessagingPayload
	}
	b = binary.BigEndian.AppendUint64(b, r.Offset)
	return append(b, r.Token[:]...), nil
}

func decodeRef(b []byte) (DeliveryRef, []byte, error) {
	if len(b) < 2 {
		return DeliveryRef{}, nil, ErrInvalidMessagingPayload
	}
	end := 2 + int(binary.BigEndian.Uint16(b[:2]))
	if len(b) < end+24 {
		return DeliveryRef{}, nil, ErrInvalidMessagingPayload
	}

	topic, err := DecodeTopic(b[:end])
	if err != nil {
		return DeliveryRef{}, nil, err
	}
	r := DeliveryRef{
		Topic:  topic,
		Offset: binary.BigEndian.Uint64(b[end : end+8]),
	}
	copy(r.Token[:], b[end+8:end+24])
	if r.Token == (DeliveryToken{}) {
		return DeliveryRef{}, nil, ErrInvalidMessagingPayload
	}
	return r, b[end+24:], nil
}

func DecodeDeliveryRef(b []byte) (DeliveryRef, error) {
	r, rest, err := decodeRef(b)
	if err != nil || len(rest) != 0 {
		return DeliveryRef{}, ErrInvalidMessagingPayload
	}
	return r, nil
}

func EncodeNack(r DeliveryRef, reason string) ([]byte, error) {
	if !ValidFailureReason(reason) {
		return nil, ErrInvalidMessagingPayload
	}
	b, err := EncodeDeliveryRef(r)
	if err != nil {
		return nil, err
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(reason)))
	return append(b, []byte(reason)...), nil
}

func DecodeNack(b []byte) (DeliveryRef, string, error) {
	r, rest, err := decodeRef(b)
	if err != nil || len(rest) < 2 {
		return DeliveryRef{}, "", ErrInvalidMessagingPayload
	}
	n := int(binary.BigEndian.Uint16(rest[:2]))
	reason := string(rest[2:])
	if n != len(reason) || !ValidFailureReason(reason) {
		return DeliveryRef{}, "", ErrInvalidMessagingPayload
	}
	return r, reason, nil
}

func EncodeDeadLetterInfo(info *DeadLetterInfo) []byte {
	if info == nil {
		return []byte{0}
	}
	b := binary.BigEndian.AppendUint64([]byte{1}, info.Offset)
	b = append(b, info.MessageID[:]...)
	b = binary.BigEndian.AppendUint32(b, info.Attempts)
	b = binary.BigEndian.AppendUint64(b, uint64(info.FailedNS))
	b = append(b, info.TransferID[:]...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(info.Reason)))
	return append(b, info.Reason...)
}

func DecodeDeadLetterInfo(b []byte) (*DeadLetterInfo, error) {
	if len(b) == 1 && b[0] == 0 {
		return nil, nil
	}
	if len(b) < 71 || b[0] != 1 {
		return nil, ErrInvalidMessagingPayload
	}
	info := &DeadLetterInfo{
		Offset:   binary.BigEndian.Uint64(b[1:9]),
		Attempts: binary.BigEndian.Uint32(b[25:29]),
		FailedNS: int64(binary.BigEndian.Uint64(b[29:37])),
		Reason:   string(b[71:]),
	}
	copy(info.MessageID[:], b[9:25])
	copy(info.TransferID[:], b[37:69])
	if int(binary.BigEndian.Uint16(b[69:71])) != len(info.Reason) ||
		info.Attempts == 0 || info.FailedNS <= 0 || info.Reason == "" ||
		!ValidFailureReason(info.Reason) {
		return nil, ErrInvalidMessagingPayload
	}
	return info, nil
}
