package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

const HeaderSize = 16

const TrailerSize = 4

const magic uint32 = 0x514c4f47 // QLOG
var ErrCorrupt = errors.New("corrupt log record")

// Body reuses a present QLP FETCH payload, including the receipt and message data.
func Encode(m *protocol.Message, max uint32) ([]byte, error) {
	if m == nil {
		return nil, ErrCorrupt
	}
	if err := protocol.ValidateData(m.Data); err != nil {
		return nil, err
	}
	if protocol.DataSize(m.Data)+protocol.FetchOverhead > int(max) {
		return nil, protocol.ErrPayloadTooLarge
	}

	payload := protocol.EncodeFetch(m)
	out := make([]byte, HeaderSize+len(payload)+TrailerSize)
	binary.BigEndian.PutUint32(out[:4], magic)
	out[4] = 1 // disk format version; bytes 5:8 reserved
	binary.BigEndian.PutUint32(out[8:12], uint32(len(payload)))
	binary.BigEndian.PutUint32(out[12:16], crc32.ChecksumIEEE(out[:12]))
	copy(out[HeaderSize:], payload)
	binary.BigEndian.PutUint32(out[len(out)-4:], crc32.ChecksumIEEE(payload))
	return out, nil
}

// DecodeAt returns UnexpectedEOF only for a physically incomplete record.
// A complete invalid header, checksum or payload is corruption, even at EOF.
func DecodeAt(r io.ReaderAt, pos, fileSize int64, max uint32) (*protocol.Message, int64, error) {
	if pos < 0 || pos > fileSize {
		return nil, 0, ErrCorrupt
	}
	if pos == fileSize {
		return nil, 0, io.EOF
	}
	if fileSize-pos < HeaderSize {
		return nil, 0, io.ErrUnexpectedEOF
	}

	var h [HeaderSize]byte
	if _, err := r.ReadAt(h[:], pos); err != nil {
		return nil, 0, fmt.Errorf("read header: %w", err)
	}

	n := binary.BigEndian.Uint32(h[8:12])
	if binary.BigEndian.Uint32(h[:4]) != magic ||
		h[4] != 1 ||
		h[5] != 0 ||
		h[6] != 0 ||
		h[7] != 0 ||
		crc32.ChecksumIEEE(h[:12]) != binary.BigEndian.Uint32(h[12:]) ||
		n < protocol.FetchOverhead+8 ||
		n > max {
		return nil, 0, ErrCorrupt
	}

	total := int64(HeaderSize) + int64(n) + TrailerSize
	if total > fileSize-pos {
		return nil, 0, io.ErrUnexpectedEOF
	}

	b := make([]byte, int(n)+TrailerSize)
	if _, err := r.ReadAt(b, pos+HeaderSize); err != nil {
		return nil, 0, fmt.Errorf("read record: %w", err)
	}
	if crc32.ChecksumIEEE(b[:n]) != binary.BigEndian.Uint32(b[n:]) {
		return nil, 0, ErrCorrupt
	}

	m, err := protocol.DecodeFetch(b[:n])
	if err != nil || m == nil {
		return nil, 0, ErrCorrupt
	}

	return m, total, nil
}
