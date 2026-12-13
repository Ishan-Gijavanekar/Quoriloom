package server

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"
)

func TestTCPServer(t *testing.T) {
	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	srv := New(logger, 100)

	done := make(chan error, 1)

	go func() {
		done <- srv.Serve(ctx, listener)
	}()

	conn, err := net.DialTimeout(
		"tcp",
		listener.Addr().String(),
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

	message := "Hello Quoriloom"

	if _, err := io.WriteString(conn, message); err != nil {
		t.Fatal(err)
	}

	buffer := make([]byte, len(message))

	if _, err := io.ReadFull(conn, buffer); err != nil {
		t.Fatal(err)
	}

	if string(buffer) != message {
		t.Errorf(
			"expected %q, received %q",
			message,
			string(buffer),
		)
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("server shutdown timed out")
	}
}
