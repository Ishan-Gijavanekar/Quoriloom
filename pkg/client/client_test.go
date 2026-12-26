//go:build linux

package client_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/broker"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/config"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivary"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/server"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func TestClientIntegration(t *testing.T) {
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
		delivary.DefaultOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})

	srv, err := server.New(
		logger,
		cfg,
		engine,
	)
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

	c, err := client.Dial(
		listener.Addr().String(),
		3*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}

	// Test arbitrary binary data.
	payload := []byte{0x00, 0x01, 0xFF, 0x51, 0x4C}

	response, err := c.Echo(payload)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(response, payload) {
		t.Fatal("binary echo mismatch")
	}

	// The client must respect the negotiated size.
	_, err = c.Echo(make([]byte, 1025))

	if !errors.Is(
		err,
		protocol.ErrPayloadTooLarge,
	) {
		t.Fatalf(
			"expected payload limit error, got %v",
			err,
		)
	}

	// Local validation errors must not break the connection.
	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}

	// Concurrent requests on the same SDK connection.
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)

		go func(id byte) {
			defer wg.Done()

			message := []byte{id, 0xAA}

			result, err := c.Echo(message)
			if err != nil {
				t.Error(err)
				return
			}

			if !bytes.Equal(result, message) {
				t.Error("concurrent response mismatch")
			}
		}(byte(i))
	}

	wg.Wait()

	if err := c.Disconnect(); err != nil {
		t.Fatal(err)
	}

	if err := c.Ping(); !errors.Is(
		err,
		client.ErrClientClosed,
	) {
		t.Fatalf(
			"expected closed client error, got %v",
			err,
		)
	}
}
