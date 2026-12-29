//go:build linux

package server

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/broker"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/config"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func startTestServer(t *testing.T) string {
	t.Helper()

	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	cfg := config.ServerConfig{
		MaxConnections:      10,
		MaxPayloadBytes:     1024,
		ReadTimeoutSeconds:  5,
		WriteTimeoutSeconds: 5,
	}

	engine, err := broker.Open(
		broker.DefaultLimits(),
		cfg.MaxPayloadBytes,
		storage.Options{
			Directory:           t.TempDir(),
			SyncMode:            "sync",
			SegmentBytes:        int64(cfg.MaxPayloadBytes) + 20,
			IndexStride:         4,
			MaintenanceInterval: time.Second,
		},
		delivery.DefaultOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})

	srv, err := New(logger, cfg, engine)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen(
		"tcp",
		"127.0.0.1:0",
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(
		context.Background(),
	)

	done := make(chan error, 1)

	go func() {
		done <- srv.Serve(ctx, listener)
	}()

	t.Cleanup(func() {
		cancel()

		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("server shutdown timed out")
		}
	})

	return listener.Addr().String()
}

func TestProtocolSession(t *testing.T) {
	address := startTestServer(t)

	conn, err := net.DialTimeout(
		"tcp",
		address,
		time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.SetDeadline(
		time.Now().Add(3 * time.Second),
	); err != nil {
		t.Fatal(err)
	}

	codec, err := protocol.NewCodec(1024)
	if err != nil {
		t.Fatal(err)
	}

	exchange := func(
		id uint32,
		op protocol.Opcode,
		payload []byte,
	) *protocol.Frame {
		t.Helper()

		request := protocol.NewRequest(
			op,
			id,
			payload,
		)

		if err := codec.WriteFrame(
			conn,
			request,
		); err != nil {
			t.Fatal(err)
		}

		response, err := codec.ReadFrame(conn)
		if err != nil {
			t.Fatal(err)
		}

		if !response.IsResponse() ||
			response.RequestID != id ||
			response.Opcode != op {
			t.Fatal("invalid response correlation")
		}

		return response
	}

	assertError := func(
		response *protocol.Frame,
		expected protocol.ErrorCode,
	) {
		t.Helper()

		if !response.IsError() {
			t.Fatal("expected error response")
		}

		remoteError, err := protocol.ParseRemoteError(
			response.Payload,
		)
		if err != nil {
			t.Fatal(err)
		}

		if remoteError.Code != expected {
			t.Fatalf(
				"expected code %d, got %d",
				expected,
				remoteError.Code,
			)
		}
	}

	// PING before handshake must fail.
	response := exchange(
		1,
		protocol.OpPing,
		nil,
	)

	assertError(
		response,
		protocol.CodeHandshakeRequired,
	)

	// Complete handshake.
	response = exchange(
		2,
		protocol.OpHandshake,
		nil,
	)

	if response.IsError() ||
		len(response.Payload) != 4 {
		t.Fatal("handshake failed")
	}

	if binary.BigEndian.Uint32(
		response.Payload,
	) != 1024 {
		t.Fatal("incorrect negotiated payload size")
	}

	// Duplicate handshake must fail.
	response = exchange(
		3,
		protocol.OpHandshake,
		nil,
	)

	assertError(
		response,
		protocol.CodeAlreadyHandshaken,
	)

	// Unsupported operation.
	response = exchange(
		4,
		protocol.Opcode(255),
		nil,
	)

	assertError(
		response,
		protocol.CodeUnknownOperation,
	)

	// Invalid PING payload.
	response = exchange(
		5,
		protocol.OpPing,
		[]byte("invalid"),
	)

	assertError(
		response,
		protocol.CodeInvalidPayload,
	)

	// The connection remains usable after operation errors.
	response = exchange(
		6,
		protocol.OpPing,
		nil,
	)

	if response.IsError() ||
		string(response.Payload) != "PONG" {
		t.Fatal("ping failed")
	}

	// Echo.
	response = exchange(
		7,
		protocol.OpEcho,
		[]byte("Quoriloom"),
	)

	if response.IsError() ||
		string(response.Payload) != "Quoriloom" {
		t.Fatal("echo failed")
	}

	// Disconnect.
	response = exchange(
		8,
		protocol.OpDisconnect,
		nil,
	)

	if response.IsError() ||
		len(response.Payload) != 0 {
		t.Fatal("disconnect failed")
	}

	_, err = codec.ReadFrame(conn)

	if err != io.EOF {
		// ReadFrame wraps the underlying I/O error.
		if !isEOF(err) {
			t.Fatalf(
				"expected connection closure, got %v",
				err,
			)
		}
	}
}

func isEOF(err error) bool {
	for err != nil {
		if err == io.EOF {
			return true
		}

		wrapped, ok := err.(interface {
			Unwrap() error
		})
		if !ok {
			return false
		}

		err = wrapped.Unwrap()
	}

	return false
}
