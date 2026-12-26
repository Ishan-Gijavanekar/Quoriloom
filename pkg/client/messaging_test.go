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

func startMessagingBroker(t *testing.T, dir string) (string, func()) {
	t.Helper()
	return startDeliveryServer(t, dir, delivary.DefaultOptions())
}

func startDeliveryServer(t *testing.T, dir string, options delivary.Options) (string, func()) {
	t.Helper()
	cfg := config.ServerConfig{
		MaxConnections:      10,
		MaxPayloadBytes:     1024,
		ReadTimeoutSeconds:  5,
		WriteTimeoutSeconds: 5,
	}
	limits := broker.Limits{
		MaxTopics:           4,
		MaxMessagesPerTopic: 2,
		MaxBytesPerTopic:    2048,
		MaxTotalBytes:       4096,
	}
	store := storage.Options{
		Directory:           dir,
		SyncMode:            "sync",
		SegmentBytes:        1060,
		IndexStride:         2,
		MaintenanceInterval: time.Second,
	}
	engine, err := broker.Open(limits, cfg.MaxPayloadBytes, store, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	srv, err := server.New(slog.New(slog.NewTextHandler(io.Discard, nil)), cfg, engine)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	maintenanceDone := make(chan struct{})
	go func() {
		defer close(maintenanceDone)
		engine.RunMaintainance(ctx, func(err error) {
			t.Error(err)
			cancel()
		})
	}()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, listener) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(3 * time.Second):
				t.Error("shutdown timed out")
			}
			<-maintenanceDone
			if err := engine.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

func dialMessaging(t *testing.T, address string) *client.Client {
	t.Helper()
	c, err := client.Dial(address, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func assertRemoteCode(t *testing.T, err error, want protocol.ErrorCode) {
	t.Helper()
	var remote *protocol.RemoteError
	if !errors.As(err, &remote) || remote.Code != want {
		t.Fatalf("want remote code %d, got %v", want, err)
	}
}

func TestMessagingEndToEnd(t *testing.T) {
	dir := t.TempDir()
	address, stop := startMessagingBroker(t, dir)
	producer := dialMessaging(t, address)
	consumer := dialMessaging(t, address)
	if err := producer.CreateTopic("orders"); err != nil {
		t.Fatal(err)
	}
	assertRemoteCode(t, producer.CreateTopic("orders"), protocol.CodeTopicExsists)
	page, err := consumer.ListTopic("", 10)
	if err != nil || len(page.Names) != 1 || page.Names[0] != "orders" || page.More {
		t.Fatal(page, err)
	}
	data := protocol.MessageData{Key: []byte{0, 255}, Headers: []protocol.Header{{Name: "format", Value: []byte{0, 1}}}, Body: []byte{255, 0, 42}}
	receipt, err := producer.Publish("orders", data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = producer.Publish("orders", protocol.MessageData{}); err != nil {
		t.Fatal(err)
	}
	_, err = producer.Publish("orders", protocol.MessageData{})
	assertRemoteCode(t, err, protocol.CodeQueueFull)
	assertRemoteCode(t, producer.DeleteTopic("orders"), protocol.CodeTopicNotEmpty)
	m, err := consume(consumer, "orders")
	if err != nil || m == nil || m.Receipt != receipt ||
		!bytes.Equal(m.Data.Body, data.Body) ||
		!bytes.Equal(m.Data.Key, data.Key) ||
		len(m.Data.Headers) != 1 ||
		m.Data.Headers[0].Name != "format" ||
		!bytes.Equal(m.Data.Headers[0].Value, data.Headers[0].Value) {
		t.Fatal("message mismatch", m, err)
	}
	m, err = consume(consumer, "orders")
	if err != nil || m == nil || m.Receipt.Sequence != 1 || len(m.Data.Body) != 0 {
		t.Fatal("empty message mismatch", m, err)
	}
	m, err = consume(consumer, "orders")
	if err != nil || m != nil {
		t.Fatal("empty queue mismatch", m, err)
	}
	if err = producer.DeleteTopic("orders"); err != nil {
		t.Fatal(err)
	}
	_, err = consume(consumer, "orders")
	assertRemoteCode(t, err, protocol.CodeTopicNotFound)
	if err = producer.Ping(); err != nil {
		t.Fatal(err)
	}
	if err = producer.CreateTopic("persistent"); err != nil {
		t.Fatal(err)
	}
	if _, err = producer.Publish("persistent", data); err != nil {
		t.Fatal(err)
	}
	stop()
	restarted, _ := startMessagingBroker(t, dir)
	c := dialMessaging(t, restarted)
	m, err = consume(c, "persistent")
	if err != nil || m == nil || !bytes.Equal(m.Data.Body, data.Body) {
		t.Fatal("restart lost message", m, err)
	}
	o, err := c.Offsets("persistent")
	if err != nil || o.Cursor != 1 || o.End != 1 {
		t.Fatal(o, err)
	}
	m, err = c.ReadAt("persistent", 0)
	if err != nil || m == nil || !bytes.Equal(m.Data.Body, data.Body) {
		t.Fatal(m, err)
	}
	_, err = c.ReadAt("persistent", 1)
	assertRemoteCode(t, err, protocol.CodeOffsetOutOfRange)
}

func TestMalformedMessagingRequest(t *testing.T) {
	address, _ := startMessagingBroker(t, t.TempDir())
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err = conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	codec, err := protocol.NewCodec(1024)
	if err != nil {
		t.Fatal(err)
	}
	call := func(id uint32, op protocol.Opcode, p []byte) *protocol.Frame {
		t.Helper()
		if err := codec.WriteFrame(conn, protocol.NewRequest(op, id, p)); err != nil {
			t.Fatal(err)
		}
		r, err := codec.ReadFrame(conn)
		if err != nil {
			t.Fatal(err)
		}
		if !r.IsResponse() || r.RequestID != id || r.Opcode != op {
			t.Fatal("bad correlation")
		}
		return r
	}
	if r := call(1, protocol.OpHandshake, nil); r.IsError() {
		t.Fatal("handshake failed")
	}
	r := call(2, protocol.OpPublish, []byte{255, 255})
	if !r.IsError() {
		t.Fatal("malformed request accepted")
	}
	remote, err := protocol.ParseRemoteError(r.Payload)
	if err != nil || remote.Code != protocol.CodeInvalidPaylod {
		t.Fatal(remote, err)
	}
	if r = call(3, protocol.OpPing, nil); r.IsError() || string(r.Payload) != "PONG" {
		t.Fatal("connection unusable after payload error")
	}
}

func consume(c *client.Client, topic string) (*protocol.Message, error) {
	d, err := c.Recceive(topic)
	if err != nil || d == nil {
		return nil, err
	}
	if err = c.Ack(d.Ref); err != nil {
		return nil, err
	}
	return d.Message, nil
}
