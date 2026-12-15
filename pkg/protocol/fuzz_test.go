package protocol

import (
	"bytes"
	"testing"
)

func FuzzReadFrame(f *testing.F) {
	codec, err := NewCodec(4096)
	if err != nil {
		f.Fatal(err)
	}

	var validFrame bytes.Buffer

	err = codec.WriteFrame(
		&validFrame,
		NewRequest(
			OpEcho,
			1,
			[]byte("Quoriloom"),
		),
	)
	if err != nil {
		f.Fatal(err)
	}

	f.Add(validFrame.Bytes())
	f.Add([]byte{})
	f.Add([]byte{0x51, 0x4C})
	f.Add([]byte("invalid frame"))

	f.Fuzz(func(t *testing.T, data []byte) {
		reader := bytes.NewReader(data)

		frame, err := codec.ReadFrame(reader)
		if err != nil {
			// Malformed input is expected.
			return
		}

		if frame.RequestID == 0 {
			t.Fatal("decoded invalid request ID")
		}

		if len(frame.Payload) > 4096 {
			t.Fatal("decoded oversized payload")
		}

		var encoded bytes.Buffer

		if err := codec.WriteFrame(
			&encoded,
			frame,
		); err != nil {
			t.Fatalf(
				"valid frame cannot be encoded: %v",
				err,
			)
		}

		consumed := len(data) - reader.Len()

		if !bytes.Equal(
			data[:consumed],
			encoded.Bytes(),
		) {
			t.Fatal("frame round-trip mismatch")
		}
	})
}
