//go:build linux

package broker

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/partition"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func createPartitions(t testing.TB, b *Broker, count uint32) {
	t.Helper()
	if err := b.CreatePartitionedTopic("orders", count); err != nil {
		t.Fatal(err)
	}
}

func putPartition(t testing.TB, b *Broker, id uint32, key, body []byte) protocol.PartitionReceipt {
	t.Helper()
	r, err := b.PublishPartition(protocol.PublishRequest{
		Topic: "orders", Data: protocol.MessageData{Key: key, Body: body},
	}, id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func leasePartition(t *testing.T, b *Broker, owner protocol.DeliveryToken, id uint32) protocol.PartitionRef {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		lease, err := b.ClaimPartition(owner, "orders", id)
		if err != nil {
			t.Fatal(err)
		}
		if lease != nil {
			return protocol.PartitionRef{
				Partition: id,
				Ref: protocol.DeliveryRef{
					Topic: "orders", Offset: lease.Offset, Token: lease.Token,
				},
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("partition lease timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func offsetsAre(t *testing.T, b *Broker, id uint32, start, end, cursor uint64) {
	t.Helper()
	got, err := b.PartitionOffsets("orders", id)
	want := protocol.Offsets{Start: start, End: end, Cursor: cursor}
	if err != nil || got != want {
		t.Fatalf("partition %d offsets=%+v want=%+v err=%v", id, got, want, err)
	}
}

func TestPartitionRoutingAndOffsets(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	createPartitions(t, b, 3)
	count, err := b.DescribeTopic("orders")
	if err != nil || count != 3 {
		t.Fatal(count, err)
	}

	for i := uint32(0); i < 6; i++ {
		receipt := putPartition(t, b, protocol.AutoPartition, nil, []byte("unkeyed"))
		if receipt.Partition != i%3 || receipt.Receipt.Sequence != uint64(i/3) {
			t.Fatal(receipt)
		}
	}
	key := []byte{0, 255, 1}
	first := putPartition(t, b, protocol.AutoPartition, key, []byte("keyed"))
	second := putPartition(t, b, protocol.AutoPartition, key, []byte("keyed again"))
	if first.Partition != second.Partition ||
		second.Receipt.Sequence != first.Receipt.Sequence+1 {
		t.Fatal(first, second)
	}
	explicit := putPartition(t, b, 2, nil, []byte("explicit"))
	if explicit.Partition != 2 {
		t.Fatal(explicit)
	}
	m, err := b.ReadPartitionAt("orders", 2, explicit.Receipt.Sequence)
	if err != nil || m.Receipt != explicit.Receipt {
		t.Fatal(m, err)
	}

	if _, err := b.Publish(protocol.PublishRequest{Topic: "orders"}); !errors.Is(err, ErrPartitionRequired) {
		t.Fatal(err)
	}
	if _, err := b.PartitionOffsets("orders", 3); !errors.Is(err, ErrInvalidPartition) {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openTest(t, dir)
	count, err = b.DescribeTopic("orders")
	if err != nil || count != 3 {
		t.Fatal(count, err)
	}
	after := putPartition(t, b, protocol.AutoPartition, key, nil)
	if after.Partition != first.Partition {
		t.Fatal("key remapped after restart", after)
	}
	if _, err := b.ReadPartitionAt("orders", 2, explicit.Receipt.Sequence); err != nil {
		t.Fatal(err)
	}
}

func TestPartitionCommitAndRetryIsolation(t *testing.T) {
	dir := t.TempDir()
	options := deliveryOptions()
	options.Retry.MaxAttempts = 2
	b := openDelivery(t, dir, options)
	createPartitions(t, b, 2)
	putPartition(t, b, 0, nil, []byte("zero"))
	putPartition(t, b, 0, nil, []byte("zero next"))
	putPartition(t, b, 1, nil, []byte("one"))
	owner := protocol.DeliveryToken{1}
	first := leasePartition(t, b, owner, 0)
	other := leasePartition(t, b, owner, 1)
	offsetsAre(t, b, 0, 0, 2, 0)
	offsetsAre(t, b, 1, 0, 1, 0)

	wrong := first
	wrong.Partition = 1
	if err := b.AckPartition(owner, wrong); !errors.Is(err, ErrStaleDelivery) {
		t.Fatal(err)
	}
	commit := protocol.CommitRequest{
		Partition: 0, Topic: "orders", Next: 2, Token: first.Ref.Token,
	}
	if _, err := b.CommitOffset(owner, commit); !errors.Is(err, ErrInvalidCommit) {
		t.Fatal(err)
	}
	commit.Next = 1
	if _, err := b.CommitOffset(protocol.DeliveryToken{2}, commit); !errors.Is(err, ErrStaleDelivery) {
		t.Fatal(err)
	}
	if _, err := b.CommitOffset(owner, commit); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CommitOffset(owner, commit); err != nil {
		t.Fatal("duplicate commit", err)
	}
	offsetsAre(t, b, 0, 0, 2, 1)
	offsetsAre(t, b, 1, 0, 1, 0)

	if err := b.NackPartition(owner, other, "retry"); err != nil {
		t.Fatal(err)
	}
	retry := leasePartition(t, b, owner, 1)
	if retry.Ref.Offset != other.Ref.Offset || retry.Ref.Token == other.Ref.Token {
		t.Fatal(retry)
	}
	if err := b.NackPartition(owner, retry, "exhausted"); err != nil {
		t.Fatal(err)
	}
	if err := b.Maintain(); err != nil {
		t.Fatal(err)
	}
	offsetsAre(t, b, 1, 0, 1, 1)
	info, err := b.PartitionDLQNext("orders", 1, 0)
	if err != nil || info == nil || info.Attempts != 2 {
		t.Fatal(info, err)
	}
	if info, err := b.PartitionDLQNext("orders", 0, 0); err != nil || info != nil {
		t.Fatal(info, err)
	}

	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openDelivery(t, dir, options)
	offsetsAre(t, b, 0, 0, 2, 1)
	offsetsAre(t, b, 1, 0, 1, 1)
	recovered, err := b.PartitionDLQNext("orders", 1, 0)
	if err != nil || recovered == nil || recovered.TransferID != info.TransferID {
		t.Fatal(recovered, err)
	}
	next := leasePartition(t, b, owner, 0)
	if next.Ref.Offset != 1 {
		t.Fatal(next)
	}
	commit.Next = 0
	if _, err := b.CommitOffset(owner, commit); !errors.Is(err, ErrInvalidCommit) {
		t.Fatal(err)
	}
}

func TestPartitionDLQTotalLimit(t *testing.T) {
	options := deliveryOptions()
	options.Retry.MaxAttempts = 1
	b := openDelivery(t, t.TempDir(), options)
	createPartitions(t, b, 3)
	owner := protocol.DeliveryToken{1}
	for _, id := range []uint32{1, 2} {
		putPartition(t, b, id, nil, []byte("failed"))
		if err := b.NackPartition(owner, leasePartition(t, b, owner, id), "failed"); err != nil {
			t.Fatal(err)
		}
		if err := b.Maintain(); err != nil {
			t.Fatal(err)
		}
		if id == 1 {
			offsetsAre(t, b, 1, 0, 1, 1)
			b.deliveryOptions.MaxDLQTotalBytes = b.topics["orders"].parts[1].dead.Bytes()
		}
	}
	offsetsAre(t, b, 2, 0, 1, 0)
	if _, err := b.ClaimPartition(owner, "orders", 2); !errors.Is(err, ErrDLQFull) {
		t.Fatal(err)
	}
}

func TestReleaseOwnerAcrossPartitions(t *testing.T) {
	b := openDelivery(t, t.TempDir(), deliveryOptions())
	createPartitions(t, b, 2)
	putPartition(t, b, 0, nil, nil)
	putPartition(t, b, 1, nil, nil)
	owner := protocol.DeliveryToken{1}
	first := leasePartition(t, b, owner, 0)
	second := leasePartition(t, b, owner, 1)
	if err := b.ReleaseOwner(owner); err != nil {
		t.Fatal(err)
	}
	for id, previous := range []protocol.PartitionRef{first, second} {
		next := leasePartition(t, b, protocol.DeliveryToken{2}, uint32(id))
		if next.Ref.Token == previous.Ref.Token {
			t.Fatalf("partition %d retained disconnected owner's lease", id)
		}
	}
}

func TestPartitionBatchAndRetention(t *testing.T) {
	opts := testOptions(t.TempDir())
	opts.RetentionBytes = 1
	b, err := Open(testLimits(), 256, opts, delivery.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	createPartitions(t, b, 2)

	// Messages rotate both logs. Partition 0 is consumed, partition 1 is not.
	for i := 0; i < 3; i++ {
		for p := uint32(0); p < 2; p++ {
			putPartition(t, b, p, nil, bytes.Repeat([]byte{byte(i)}, 180))
		}
	}
	owner := protocol.DeliveryToken{1}
	for i := 0; i < 3; i++ {
		if err := b.AckPartition(owner, leasePartition(t, b, owner, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Maintain(); err != nil {
		t.Fatal(err)
	}
	offsetsAre(t, b, 0, 2, 3, 3)
	offsetsAre(t, b, 1, 0, 3, 0)

	req := protocol.BatchRequest{Partition: 0, Topic: "orders", Offset: 0, Limit: 3}
	if _, err := b.ReadBatch(req); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal(err)
	}
	req.Partition = 1
	raw, err := b.ReadBatch(req)
	if err != nil || len(raw) > 256 {
		t.Fatal(len(raw), err)
	}
	messages, err := protocol.DecodeBatch(raw)
	if err != nil || len(messages) != 1 || messages[0].Receipt.Sequence != 0 {
		t.Fatal(messages, err)
	}
	offsetsAre(t, b, 1, 0, 3, 0)
	req.Offset = 3 // end is a legal empty diagnostic batch
	raw, err = b.ReadBatch(req)
	if err != nil {
		t.Fatal(err)
	}
	messages, err = protocol.DecodeBatch(raw)
	if err != nil || len(messages) != 0 {
		t.Fatal(messages, err)
	}

	// Fill an individual message up to the old FETCH limit; batch overhead
	// cannot fit, but the single-read API still can.
	receipt := putPartition(t, b, 1, nil, bytes.Repeat([]byte{1}, 215))
	req.Offset = receipt.Receipt.Sequence
	if _, err := b.ReadBatch(req); !errors.Is(err, ErrBatchTooSmall) {
		t.Fatal(err)
	}
	if m, err := b.ReadPartitionAt("orders", 1, req.Offset); err != nil || len(m.Data.Body) != 215 {
		t.Fatal(m, err)
	}
}

func TestPhase5PartitionZeroMigration(t *testing.T) {
	dir := t.TempDir()
	options := deliveryOptions()
	options.Retry.MaxAttempts = 1
	b := openDelivery(t, dir, options)
	createPartitions(t, b, 1)
	putPartition(t, b, 0, nil, []byte("old dead letter"))
	putPartition(t, b, 0, nil, []byte("pending"))
	owner := protocol.DeliveryToken{1}
	if err := b.NackPartition(owner, leasePartition(t, b, owner, 0), "old failure"); err != nil {
		t.Fatal(err)
	}
	if err := b.Maintain(); err != nil {
		t.Fatal(err)
	}
	before, err := b.DLQNext("orders", 0)
	if err != nil || before == nil {
		t.Fatal(before, err)
	}
	path := b.path("orders")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Construct the equivalent Phase 5 flat layout: no partition manifest.
	if err := os.Remove(filepath.Join(path, "partitions.meta")); err != nil {
		t.Fatal(err)
	}
	b = openDelivery(t, dir, options)
	offsetsAre(t, b, 0, 0, 2, 1)
	after, err := b.PartitionDLQNext("orders", 0, 0)
	if err != nil || after == nil || after.TransferID != before.TransferID {
		t.Fatal(after, err)
	}
	if _, err := os.Stat(filepath.Join(path, "partitions.meta")); err != nil {
		t.Fatal(err)
	}
	if next := leasePartition(t, b, owner, 0); next.Ref.Offset != 1 {
		t.Fatal(next)
	}
}

func TestPartitionLimitsAndConcurrentPublish(t *testing.T) {
	opts := partition.Options{MaxPerTopic: 4, MaxTotal: 4}
	b, err := OpenPartitioned(testLimits(), 256, testOptions(t.TempDir()), delivery.DefaultOptions(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.CreatePartitionedTopic("bad", 0); !errors.Is(err, ErrPartitionLimit) {
		t.Fatal(err)
	}
	createPartitions(t, b, 4)
	if err := b.CreateTopic("too-many"); !errors.Is(err, ErrPartitionLimit) {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for p := uint32(0); p < 4; p++ {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := uint64(0); i < 20; i++ {
				r, err := b.PublishPartition(protocol.PublishRequest{
					Topic: "orders", Data: protocol.MessageData{Body: []byte("concurrent")},
				}, p)
				if err != nil || r.Receipt.Sequence != i || r.Partition != p {
					t.Errorf("partition=%d offset=%d receipt=%+v err=%v", p, i, r, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	for p := uint32(0); p < 4; p++ {
		offsetsAre(t, b, p, 0, 20, 0)
	}
}

func BenchmarkPartitionPublish(b *testing.B) {
	for _, count := range []uint32{1, 4} {
		b.Run(fmt.Sprintf("partitions=%d", count), func(b *testing.B) {
			// Run with -benchtime=100x to bound persistent disk usage.
			if b.N > 10000 {
				b.Skip("use a bounded benchmark count")
			}
			engine := openTest(b, b.TempDir())
			createPartitions(b, engine, count)
			req := protocol.PublishRequest{
				Topic: "orders", Data: protocol.MessageData{Body: []byte("benchmark")},
			}
			var next atomic.Uint32
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					id := (next.Add(1) - 1) % count
					if _, err := engine.PublishPartition(req, id); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func TestTopicQuotaAcrossPartitions(t *testing.T) {
	limits := testLimits()
	limits.MaxMessagesPerTopic = 2
	engine, err := Open(limits, 256, testOptions(t.TempDir()), delivery.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	createPartitions(t, engine, 2)
	putPartition(t, engine, 0, nil, nil)
	putPartition(t, engine, 1, nil, nil)
	req := protocol.PublishRequest{Topic: "orders"}
	if _, err := engine.PublishPartition(req, 1); !errors.Is(err, ErrQueueFull) {
		t.Fatal("aggregate topic count not enforced", err)
	}

	owner := protocol.DeliveryToken{1}
	if err := engine.AckPartition(owner, leasePartition(t, engine, owner, 0)); err != nil {
		t.Fatal(err)
	}
	putPartition(t, engine, 1, nil, nil)
}

func TestPartManifestMissingAfterCreation(t *testing.T) {
	dir := t.TempDir()
	engine := openTest(t, dir)
	createPartitions(t, engine, 2)
	path := engine.path("orders")
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(path, "partitions.meta")); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(testLimits(), 256, testOptions(dir), delivery.DefaultOptions())
	if err == nil {
		recovered.Close()
		t.Fatal("multi-partition topic silently downgraded")
	}
}
