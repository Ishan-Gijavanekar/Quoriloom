//go:build linux

package broker

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/record"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/commitlog"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func deliveryOptions() delivery.Options {
	d := delivery.DefaultOptions()
	d.Visibility = 5 * time.Second
	d.Retry.Base = 5 * time.Millisecond
	d.Retry.Max = 10 * time.Millisecond
	d.Retry.JitterPct = 0
	d.ScanInterval = 5 * time.Millisecond
	return d
}

func openDelivery(t *testing.T, dir string, d delivery.Options) *Broker {
	t.Helper()
	b, err := Open(testLimits(), 256, testOptions(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func claim(t *testing.T, b *Broker, owner protocol.DeliveryToken, topic string) protocol.DeliveryRef {
	t.Helper()
	until := time.Now().Add(2 * time.Second)
	for {
		l, err := b.Claim(owner, topic)
		if err != nil {
			t.Fatal(err)
		}
		if l != nil {
			return protocol.DeliveryRef{Topic: topic, Offset: l.Offset, Token: l.Token}
		}
		if time.Now().After(until) {
			t.Fatal("claim timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func cursorIs(t *testing.T, b *Broker, topic string, want uint64) {
	t.Helper()
	o, err := b.Offsets(topic)
	if err != nil || o.Cursor != want {
		t.Fatalf("cursor=%+v want=%d err=%v", o, want, err)
	}
}

func TestAckRetryOwnershipAndOrdering(t *testing.T) {
	dir := t.TempDir()
	d := deliveryOptions()
	b := openDelivery(t, dir, d)
	create(t, b, "orders")
	publish(t, b, "orders", []byte("first"))
	publish(t, b, "orders", []byte("second"))

	alice, bob := protocol.DeliveryToken{1}, protocol.DeliveryToken{2}
	first := claim(t, b, alice, "orders")
	cursorIs(t, b, "orders", 0)
	if l, err := b.Claim(bob, "orders"); l != nil || err != nil {
		t.Fatal(l, err)
	}
	if err := b.Ack(bob, first); !errors.Is(err, ErrStaleDelivery) {
		t.Fatal(err)
	}
	if err := b.Nack(alice, first, "temporary failure"); err != nil {
		t.Fatal(err)
	}
	second := claim(t, b, bob, "orders")
	if second.Offset != first.Offset || second.Token == first.Token {
		t.Fatal("bad redelivery")
	}
	if err := b.Ack(alice, first); !errors.Is(err, ErrStaleDelivery) {
		t.Fatal(err)
	}
	m, err := b.ReadDelivery(bob, second)
	if err != nil || string(m.Data.Body) != "first" {
		t.Fatal(m, err)
	}
	if err := b.Ack(bob, second); err != nil {
		t.Fatal(err)
	}
	if err := b.Ack(bob, second); err != nil {
		t.Fatal("duplicate ACK failed", err)
	}
	cursorIs(t, b, "orders", 1)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openDelivery(t, dir, d)
	cursorIs(t, b, "orders", 1)
	next := claim(t, b, alice, "orders")
	if next.Offset != 1 {
		t.Fatal(next)
	}
}

func TestDisconnectAndRestartRedelivery(t *testing.T) {
	dir := t.TempDir()
	d := deliveryOptions()
	b := openDelivery(t, dir, d)
	create(t, b, "orders")
	publish(t, b, "orders", []byte("first"))
	owner := protocol.DeliveryToken{4}
	r1 := claim(t, b, owner, "orders")
	if err := b.ReleaseOwner(owner); err != nil {
		t.Fatal(err)
	}
	r2 := claim(t, b, owner, "orders")
	if r2.Token == r1.Token || r2.Offset != r1.Offset {
		t.Fatal(r2)
	}
	// Broker Close without ReleaseOwner simulates a lease surviving shutdown.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openDelivery(t, dir, d)
	r3 := claim(t, b, protocol.DeliveryToken{5}, "orders")
	if r3.Offset != r2.Offset || r3.Token == r2.Token {
		t.Fatal(r3)
	}
	cursorIs(t, b, "orders", 0)
}

func TestVisibilityAndCredits(t *testing.T) {
	d := deliveryOptions()
	d.MaxInFlight = 2
	d.MaxPerConnection = 1
	b := openDelivery(t, t.TempDir(), d)
	for _, name := range []string{"a", "b", "c"} {
		create(t, b, name)
		publish(t, b, name, nil)
	}
	owner, other := protocol.DeliveryToken{1}, protocol.DeliveryToken{2}
	r := claim(t, b, owner, "a")
	if _, err := b.Claim(owner, "b"); !errors.Is(err, ErrDeliveryCredit) {
		t.Fatal(err)
	}
	claim(t, b, other, "b")
	if _, err := b.Claim(protocol.DeliveryToken{3}, "c"); !errors.Is(err, ErrDeliveryCredit) {
		t.Fatal(err)
	}

	// Drive the scheduler with a deterministic timestamp rather than sleeping
	// for the full visibility interval.
	b.mu.Lock()
	top := b.topics["a"]
	future := time.Unix(0, top.state.DeadlineNS)
	err := b.tickTopic("a", top, future)
	b.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = b.Ack(owner, r); !errors.Is(err, ErrStaleDelivery) {
		t.Fatal(err)
	}
	cursorIs(t, b, "a", 0)
	// Expired lease released the connection credit.
	claim(t, b, owner, "c")
}

func TestDeadLetterTransferRecovery(t *testing.T) {
	dir := t.TempDir()
	d := deliveryOptions()
	d.Retry.MaxAttempts = 1
	b := openDelivery(t, dir, d)
	create(t, b, "orders")
	body := []byte{1, 0, 255}
	receipt := publish(t, b, "orders", body)
	owner := protocol.DeliveryToken{1}
	ref := claim(t, b, owner, "orders")
	if err := b.Nack(owner, ref, "permanent failure"); err != nil {
		t.Fatal(err)
	}
	cursorIs(t, b, "orders", 0)

	// Explicitly stop at the crash boundary: durable DLQ file exists, but
	// the source cursor has NOT yet been advanced.
	top := b.topics["orders"]
	s := top.state
	m, err := top.log.Read(s.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := dlq.Build("orders", m, s.Attempt, s.FailedAtNS, s.Reason, b.maxPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err = top.dead.Put(s.Cursor, raw); err != nil {
		t.Fatal(err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openDelivery(t, dir, d)
	cursorIs(t, b, "orders", 1)
	info, err := b.DLQNext("orders", 0)
	if err != nil || info == nil || info.Attempts != 1 || info.MessageID != receipt.ID ||
		info.Reason != "permanent failure" {
		t.Fatal(info, err)
	}
	// Only one transfer, including after repeating recovery.
	if next, err := b.DLQNext("orders", 1); err != nil || next != nil {
		t.Fatal(next, err)
	}
	m, err = b.DLQRead("orders", 0)
	if err != nil || !bytes.Equal(m.Data.Body, body) {
		t.Fatal(m, err)
	}
	if err = b.DeleteTopic("orders"); !errors.Is(err, ErrTopicNotEmpty) {
		t.Fatal("DLQ history was not protected", err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openDelivery(t, dir, d)
	cursorIs(t, b, "orders", 1)
	info2, err := b.DLQNext("orders", 0)
	if err != nil || info2 == nil || info2.TransferID != info.TransferID {
		t.Fatal(info2, err)
	}
}

func TestDLQFullKeepsSourceAndCanResume(t *testing.T) {
	dir := t.TempDir()
	d := deliveryOptions()
	d.Retry.MaxAttempts = 1
	d.MaxDLQBytes, d.MaxDLQTotalBytes = 1, 1
	b := openDelivery(t, dir, d)
	create(t, b, "a")
	publish(t, b, "a", []byte("pending"))
	owner := protocol.DeliveryToken{1}
	r := claim(t, b, owner, "a")
	if err := b.Nack(owner, r, "failure"); err != nil {
		t.Fatal(err)
	}
	if err := b.Maintain(); err != nil {
		t.Fatal(err)
	}
	cursorIs(t, b, "a", 0)
	if _, err := b.Claim(owner, "a"); !errors.Is(err, ErrDLQFull) {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	d.MaxDLQBytes, d.MaxDLQTotalBytes = 1<<20, 1<<20
	b = openDelivery(t, dir, d)
	cursorIs(t, b, "a", 1)
	if info, err := b.DLQNext("a", 0); err != nil || info == nil {
		t.Fatal(info, err)
	}
}

func TestPhase4CursorMigration(t *testing.T) {
	dir := t.TempDir()
	topicDir := filepath.Join(dir, "t-61")
	if err := os.Mkdir(topicDir, 0700); err != nil {
		t.Fatal(err)
	}
	l, err := commitlog.Create(topicDir, 256, 300, 2)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < 2; i++ {
		m := &protocol.Message{
			Receipt: protocol.Receipt{ID: [16]byte{byte(i + 1)}, Sequence: i, TimestampNS: time.Now().UnixNano()},
			Data:    protocol.MessageData{Body: []byte("legacy")},
		}
		raw, err := record.Encode(m, 256)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Append(m, raw, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := metadata.SaveCursor(topicDir, 1); err != nil {
		t.Fatal(err)
	}
	b := openDelivery(t, dir, deliveryOptions())
	cursorIs(t, b, "a", 1)
	if _, err := os.Stat(filepath.Join(topicDir, "cursor.meta")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("legacy cursor remains", err)
	}
	if r := claim(t, b, protocol.DeliveryToken{1}, "a"); r.Offset != 1 {
		t.Fatal(r)
	}
}

func TestAckWriteFailureDoesNotAdvance(t *testing.T) {
	dir := t.TempDir()
	options := deliveryOptions()
	b := openDelivery(t, dir, options)
	create(t, b, "orders")
	publish(t, b, "orders", []byte("must survive"))
	owner := protocol.DeliveryToken{1}
	ref := claim(t, b, owner, "orders")

	// Block the atomic metadata write without deleting the valid state.
	temp := filepath.Join(b.path("orders"), "delivery.meta.tmp")
	if err := os.Mkdir(temp, 0700); err != nil {
		t.Fatal(err)
	}
	if err := b.Ack(owner, ref); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatal(err)
	}
	if err := os.Remove(temp); err != nil {
		t.Fatal(err)
	}
	// Close returns the stored failure; reopen validates the durable state.
	_ = b.Close()

	b = openDelivery(t, dir, options)
	cursorIs(t, b, "orders", 0)
	next := claim(t, b, protocol.DeliveryToken{2}, "orders")
	if next.Offset != 0 || next.Token == ref.Token {
		t.Fatal(next)
	}
}

func TestLegacyDeliveryFilenameMigration(t *testing.T) {
	dir := t.TempDir()
	b := openDelivery(t, dir, deliveryOptions())
	create(t, b, "orders")
	path := b.path("orders")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(path, "delivery.meta")
	legacy := filepath.Join(path, "delivary.meta")
	if err := os.Rename(current, legacy); err != nil {
		t.Fatal(err)
	}
	_ = openDelivery(t, dir, deliveryOptions())
	if _, err := os.Stat(current); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(legacy); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy metadata remains: %v", err)
	}
}
