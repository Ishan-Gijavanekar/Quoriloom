//go:build linux

package client_test

import (
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/client"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func receiveEventually(t *testing.T, c *client.Client, topic string) *client.Delivery {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)

	for {
		d, err := c.Recceive(topic)
		if err != nil {
			t.Fatal(err)
		}
		if d != nil {
			return d
		}
		if time.Now().After(deadline) {
			t.Fatal("delivery did not become eligible")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReliableDeliveryOverTCP(t *testing.T) {
	options := delivery.DefaultOptions()
	options.Visibility = time.Second
	options.ScanInterval = 10 * time.Millisecond
	options.Retry.MaxAttempts = 2
	options.Retry.Base = 20 * time.Millisecond
	options.Retry.Max = 20 * time.Millisecond
	options.Retry.JitterPct = 0

	address, _ := startDeliveryServer(t, t.TempDir(), options)
	producer := dialMessaging(t, address)
	first := dialMessaging(t, address)
	second := dialMessaging(t, address)

	if err := producer.CreateTopic("orders"); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"poison", "next"} {
		if _, err := producer.Publish("orders", protocol.MessageData{Body: []byte(body)}); err != nil {
			t.Fatal(err)
		}
	}

	_, err := first.Fetch("orders")
	assertRemoteCode(t, err, protocol.CodeManualAckRequired)
	d := receiveEventually(t, first, "orders")
	if d.Lease.Attempt != 1 {
		t.Fatal(d.Lease)
	}
	assertRemoteCode(t, second.Ack(d.Ref), protocol.CodeStaleDelivery)

	if err := first.Nack(d.Ref, "temporary"); err != nil {
		t.Fatal(err)
	}
	retry := receiveEventually(t, second, "orders")
	if retry.Ref.Offset != d.Ref.Offset || retry.Ref.Token == d.Ref.Token || retry.Lease.Attempt != 2 {
		t.Fatal(retry.Lease)
	}
	assertRemoteCode(t, first.Ack(d.Ref), protocol.CodeStaleDelivery)
	if err := second.Nack(retry.Ref, "permanent"); err != nil {
		t.Fatal(err)
	}

	next := receiveEventually(t, first, "orders")
	if next.Ref.Offset != 1 || string(next.Message.Data.Body) != "next" {
		t.Fatal(next)
	}
	info, err := second.DLQNext("orders", 0)
	if err != nil || info == nil || info.Offset != 0 || info.Attempts != 2 || info.Reason != "permanent" {
		t.Fatal(info, err)
	}
	original, err := second.DLQRead("orders", info.Offset)
	if err != nil || original == nil || string(original.Data.Body) != "poison" || original.Receipt.ID != info.MessageID {
		t.Fatal(original, err)
	}

	// Let the second message's visibility deadline expire without ACK.
	expired := receiveEventually(t, second, "orders")
	if expired.Ref.Offset != next.Ref.Offset || expired.Lease.Attempt != 2 {
		t.Fatal(expired)
	}
	assertRemoteCode(t, first.Ack(next.Ref), protocol.CodeStaleDelivery)
	if err := second.Ack(expired.Ref); err != nil {
		t.Fatal(err)
	}
	if err := second.Ack(expired.Ref); err != nil {
		t.Fatal("duplicate ACK", err)
	}
	offsets, err := producer.Offsets("orders")
	if err != nil || offsets.Cursor != 2 {
		t.Fatal(offsets, err)
	}
}

func TestDisconnectOverTCP(t *testing.T) {
	options := delivery.DefaultOptions()
	options.Visibility = 5 * time.Second
	options.ScanInterval = 10 * time.Millisecond
	options.Retry.Base = 20 * time.Millisecond
	options.Retry.Max = 20 * time.Millisecond
	options.Retry.JitterPct = 0

	address, _ := startDeliveryServer(t, t.TempDir(), options)
	producer := dialMessaging(t, address)
	first := dialMessaging(t, address)
	second := dialMessaging(t, address)

	if err := producer.CreateTopic("orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := producer.Publish("orders", protocol.MessageData{}); err != nil {
		t.Fatal(err)
	}
	d := receiveEventually(t, first, "orders")
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	next := receiveEventually(t, second, "orders")
	if next.Ref.Offset != d.Ref.Offset || next.Ref.Token == d.Ref.Token || next.Lease.Attempt != 2 {
		t.Fatal(next)
	}
	if err := second.Ack(next.Ref); err != nil {
		t.Fatal(err)
	}
}
