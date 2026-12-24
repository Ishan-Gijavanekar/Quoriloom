package record

import (
	"bytes"
	"encoding/binary"
	"errors"

	"io"
	"testing"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func TestRecordValidation(t *testing.T) {
	m := &protocol.Message{
		Receipt: protocol.Receipt{
			ID:          [16]byte{1},
			Sequence:    77,
			TimestampNS: 123,
		},
		Data: protocol.MessageData{Body: []byte{1, 0, 255}},
	}
	b, err := Encode(m, 1024)
	if err != nil {
		t.Fatal(err)
	}

	decoded, n, err := DecodeAt(bytes.NewReader(b), 0, int64(len(b)), 1024)
	if err != nil ||
		n != int64(len(b)) ||
		decoded.Receipt != m.Receipt ||
		!bytes.Equal(decoded.Data.Body, m.Data.Body) {
		t.Fatal(decoded, n, err)
	}

	for i := 1; i < len(b); i++ {
		if _, _, err = DecodeAt(bytes.NewReader(b[:i]), 0, int64(i), 1024); err != io.ErrUnexpectedEOF {
			t.Fatalf("prefix %d: %v", i, err)
		}
	}

	for _, pos := range []int{0, 8, 16, len(b) - 1} {
		bad := bytes.Clone(b)
		bad[pos] ^= 1
		if _, _, err = DecodeAt(
			bytes.NewReader(bad),
			0,
			int64(len(bad)),
			1024,
		); !errors.Is(err, ErrCorrupt) {
			t.Fatal(pos, err)
		}
	}

	bad := bytes.Clone(b)
	binary.BigEndian.PutUint32(bad[8:12], 0xffffffff)
	if _, _, err = DecodeAt(
		bytes.NewReader(bad),
		0,
		int64(len(bad)),
		1024,
	); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func FuzzDiskRecord(f *testing.F) {
	b, _ := Encode(&protocol.Message{Data: protocol.MessageData{Body: []byte("seed")}}, 4096)
	f.Add(b)
	f.Add([]byte("QLOG"))
	f.Fuzz(func(t *testing.T, data []byte) {
		m, n, err := DecodeAt(bytes.NewReader(data), 0, int64(len(data)), 4096)
		if err == nil {
			if m == nil || n <= 0 || n > int64(len(data)) {
				t.Fatal("invalid decoded result")
			}
		}
	})
}
