package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func newTestCodec(t *testing.T) *Codec {
	t.Helper()

	codec, err := NewCodec(
		DefaultMaxPaylaodSize,
	)
	if err != nil {
		t.Fatal(err)
	}

	return codec
}

func TestFrameRoundTrip(t *testing.T) {
	codec := newTestCodec(t)

	request := NewRequest(
		OpEcho,
		42,
		[]byte("Hello Quoriloom"),
	)

	var buffer bytes.Buffer

	if err := codec.WriteFrame(
		&buffer,
		request,
	); err != nil {
		t.Fatal(err)
	}

	expectedSize := MinFrameSize +
		len(request.Payload)

	if buffer.Len() != expectedSize {
		t.Fatalf(
			"expected %d bytes, got %d",
			expectedSize,
			buffer.Len(),
		)
	}

	response, err := codec.ReadFrame(&buffer)
	if err != nil {
		t.Fatal(err)
	}

	if response.Opcode != request.Opcode ||
		response.RequestID != request.RequestID ||
		response.Flags != request.Flags ||
		!bytes.Equal(
			response.Payload,
			request.Payload,
		) {
		t.Fatal("decoded frame differs from original")
	}
}

func TestFragmentedFrame(t *testing.T) {
	codec := newTestCodec(t)

	var buffer bytes.Buffer

	request := NewRequest(
		OpEcho,
		1,
		[]byte("Fragmented message"),
	)

	if err := codec.WriteFrame(
		&buffer,
		request,
	); err != nil {
		t.Fatal(err)
	}

	// Simulates receiving one byte per read.
	reader := iotest.OneByteReader(&buffer)

	frame, err := codec.ReadFrame(reader)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(frame.Payload, request.Payload) {
		t.Fatal("fragmented payload was not reconstructed")
	}
}

func TestMultipleFrames(t *testing.T) {
	codec := newTestCodec(t)

	var buffer bytes.Buffer

	for id := uint32(1); id <= 3; id++ {
		request := NewRequest(
			OpPing,
			id,
			nil,
		)

		if err := codec.WriteFrame(
			&buffer,
			request,
		); err != nil {
			t.Fatal(err)
		}
	}

	for id := uint32(1); id <= 3; id++ {
		frame, err := codec.ReadFrame(&buffer)
		if err != nil {
			t.Fatal(err)
		}

		if frame.RequestID != id {
			t.Fatalf(
				"expected request ID %d, got %d",
				id,
				frame.RequestID,
			)
		}
	}

	if buffer.Len() != 0 {
		t.Fatal("unexpected bytes remaining")
	}
}

func TestInvalidFrames(t *testing.T) {
	codec := newTestCodec(t)

	tests := []struct {
		name   string
		mutate func([]byte) []byte
		want   error
	}{
		{
			name: "invalid magic",
			mutate: func(data []byte) []byte {
				data[0] = 0
				return data
			},
			want: ErrInvalidMagic,
		},
		{
			name: "invalid version",
			mutate: func(data []byte) []byte {
				data[2] = 99
				return data
			},
			want: ErrUnsupportedVersion,
		},
		{
			name: "invalid flags",
			mutate: func(data []byte) []byte {
				data[8] = 0xFF
				return data
			},
			want: ErrInvalidFlags,
		},
		{
			name: "invalid reserved field",
			mutate: func(data []byte) []byte {
				data[10] = 1
				return data
			},
			want: ErrInvalidReserved,
		},
		{
			name: "zero request ID",
			mutate: func(data []byte) []byte {
				clear(data[4:8])
				return data
			},
			want: ErrInvalidRequestID,
		},
		{
			name: "oversized payload",
			mutate: func(data []byte) []byte {
				binary.BigEndian.PutUint32(
					data[12:16],
					DefaultMaxPaylaodSize+1,
				)
				return data
			},
			want: ErrPayloadTooLarge,
		},
		{
			name: "corrupted payload",
			mutate: func(data []byte) []byte {
				data[HeaderSize] ^= 0xFF
				return data
			},
			want: ErrChecksumMismatch,
		},
		{
			name: "truncated header",
			mutate: func(data []byte) []byte {
				return data[:5]
			},
			want: io.ErrUnexpectedEOF,
		},
		{
			name: "truncated checksum",
			mutate: func(data []byte) []byte {
				return data[:len(data)-1]
			},
			want: io.ErrUnexpectedEOF,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buffer bytes.Buffer

			request := NewRequest(
				OpEcho,
				1,
				[]byte("message"),
			)

			if err := codec.WriteFrame(
				&buffer,
				request,
			); err != nil {
				t.Fatal(err)
			}

			data := tt.mutate(buffer.Bytes())

			_, err := codec.ReadFrame(
				bytes.NewReader(data),
			)

			if !errors.Is(err, tt.want) {
				t.Fatalf(
					"expected %v, got %v",
					tt.want,
					err,
				)
			}
		})
	}
}

func TestPayloadLimit(t *testing.T) {
	codec, err := NewCodec(16)
	if err != nil {
		t.Fatal(err)
	}

	var buffer bytes.Buffer

	request := NewRequest(
		OpEcho,
		1,
		make([]byte, 17),
	)

	err = codec.WriteFrame(&buffer, request)

	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("unexpected error: %v", err)
	}

	if buffer.Len() != 0 {
		t.Fatal("invalid frame was partially written")
	}
}

func TestErrorResponse(t *testing.T) {
	codec := newTestCodec(t)

	request := NewRequest(OpPing, 1, nil)

	response := NewErrorResponse(
		request,
		CodeHandshakeRequired,
		"handshake required",
	)

	var buffer bytes.Buffer

	if err := codec.WriteFrame(
		&buffer,
		response,
	); err != nil {
		t.Fatal(err)
	}

	decoded, err := codec.ReadFrame(&buffer)
	if err != nil {
		t.Fatal(err)
	}

	if !decoded.IsResponse() || !decoded.IsError() {
		t.Fatal("incorrect response flags")
	}

	remoteError, err := ParseRemoteError(
		decoded.Payload,
	)
	if err != nil {
		t.Fatal(err)
	}

	if remoteError.Code != CodeHandshakeRequired {
		t.Fatal("incorrect remote error code")
	}
}
