package protocol

import "encoding/binary"

const (
	OpReadAt               Opcode    = 0x23
	OpOffsets              Opcode    = 0x24
	CodeOffsetOutOfRange   ErrorCode = 1200
	CodeStorageUnavailable ErrorCode = 1201
	CodeLowDisk            ErrorCode = 1202
)

type Offsets struct {
	Start  uint64
	End    uint64
	Cursor uint64
}

func EncodeReadAt(topic string, offset uint64) ([]byte, error) {
	b, err := EncodeTopic(topic)
	if err != nil {
		return nil, err
	}

	return binary.BigEndian.AppendUint64(b, offset), nil
}

func DecodeReadAt(b []byte) (string, uint64, error) {
	if len(b) < 8 {
		return "", 0, ErrInvalidMessagingPayload
	}

	name, err := DecodeTopic(b[:len(b)-8])
	if err != nil {
		return "", 0, err
	}

	return name, binary.BigEndian.Uint64(b[len(b)-8:]), nil
}

func EncodeOffsets(o Offsets) []byte {
	b := binary.BigEndian.AppendUint64(nil, o.Start)
	b = binary.BigEndian.AppendUint64(b, o.End)
	return binary.BigEndian.AppendUint64(b, o.Cursor)
}

func DecodeOffsets(b []byte) (Offsets, error) {
	if len(b) != 24 {
		return Offsets{}, ErrInvalidMessagingPayload
	}

	o := Offsets{
		binary.BigEndian.Uint64(b[:8]),
		binary.BigEndian.Uint64(b[8:16]),
		binary.BigEndian.Uint64(b[16:]),
	}
	if o.Cursor < o.Start || o.Cursor > o.End {
		return Offsets{}, ErrInvalidMessagingPayload
	}

	return o, nil
}
