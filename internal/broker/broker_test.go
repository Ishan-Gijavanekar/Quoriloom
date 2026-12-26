//go:build linux

package broker

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivary"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func testOptions(dir string) storage.Options {
	return storage.Options{
		Directory:           dir,
		SyncMode:            "sync",
		SegmentBytes:        300,
		IndexStride:         2,
		RetentionAge:        time.Hour,
		RetentionBytes:      0,
		MinFreeBytes:        0,
		MaintenanceInterval: time.Second,
	}
}

func testLimits() Limits {
	return Limits{MaxTopics: 10, MaxMessagesPerTopic: 10000, MaxBytesPerTopic: 1 << 20, MaxTotalBytes: 4 << 20}
}

func openTest(t testing.TB, dir string) *Broker {
	t.Helper()
	b, err := Open(testLimits(), 256, testOptions(dir), delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func create(t testing.TB, b *Broker, name string) {
	t.Helper()
	if err := b.CreateTopic(name); err != nil {
		t.Fatal(err)
	}
}

func publish(t testing.TB, b *Broker, name string, data []byte) protocol.Receipt {
	t.Helper()
	r, err := b.Publish(protocol.PublishRequest{
		Topic: name,
		Data: protocol.MessageData{
			Key:     []byte{0, 255},
			Headers: []protocol.Header{{Name: "format", Value: []byte{1, 0}}},
			Body:    data,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRestartCursorAndSegments(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	create(t, b, "orders")
	body := bytes.Repeat([]byte{0, 255}, 60)
	var receipts []protocol.Receipt
	for i := 0; i < 10; i++ {
		receipts = append(receipts, publish(t, b, "orders", body))
	}
	first, err := consume(b, "orders")
	if err != nil || first == nil || first.Receipt != receipts[0] {
		t.Fatal(first, err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openTest(t, dir)
	page, err := b.ListTopics(protocol.ListRequest{Limit: 10})
	if err != nil || len(page.Names) != 1 || page.Names[0] != "orders" {
		t.Fatal(page, err)
	}
	o, err := b.Offsets("orders")
	if err != nil || o != (protocol.Offsets{Start: 0, End: 10, Cursor: 1}) {
		t.Fatal(o, err)
	}
	for i, r := range receipts {
		m, err := b.ReadAt("orders", uint64(i))
		if err != nil || m == nil || m.Receipt != r ||
			!bytes.Equal(m.Data.Body, body) ||
			!bytes.Equal(m.Data.Key, []byte{0, 255}) ||
			len(m.Data.Headers) != 1 ||
			!bytes.Equal(m.Data.Headers[0].Value, []byte{1, 0}) {
			t.Fatal(i, m, err)
		}
	}
	m, err := consume(b, "orders")
	if err != nil || m == nil || m.Receipt.Sequence != 1 {
		t.Fatal(m, err)
	}
	if r := publish(t, b, "orders", nil); r.Sequence != 10 {
		t.Fatal(r)
	}
	if !errors.Is(b.DeleteTopic("orders"), ErrTopicNotEmpty) {
		t.Fatal("deleted pending topic")
	}
}

func TestTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	create(t, b, "a")
	publish(t, b, "a", []byte("one"))
	path := filepath.Join(b.path("a"), "00000000000000000000.log")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte("QLOG")); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	b = openTest(t, dir)
	st, err := os.Stat(path)
	if err != nil || st.Size() != info.Size() {
		t.Fatal("tail not truncated", err)
	}
	if r := publish(t, b, "a", []byte("two")); r.Sequence != 1 {
		t.Fatal(r)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	f, err = os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt([]byte{0}, 0); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if other, err := Open(testLimits(), 256, testOptions(dir), delivary.DefaultOptions()); err == nil {
		other.Close()
		t.Fatal("corruption accepted")
	}
}

func TestRetentionAndOffsets(t *testing.T) {
	dir := t.TempDir()
	o := testOptions(dir)
	o.RetentionBytes = 300
	b, err := Open(testLimits(), 256, o, delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	create(t, b, "a")
	for i := 0; i < 6; i++ {
		publish(t, b, "a", make([]byte, 120))
	}
	if err = b.Maintain(); err != nil {
		t.Fatal(err)
	}
	bounds, _ := b.Offsets("a")
	if bounds.Start != 0 {
		t.Fatal("unconsumed records removed")
	}
	for i := 0; i < 6; i++ {
		if m, err := consume(b, "a"); err != nil || m == nil {
			t.Fatal(m, err)
		}
	}
	if err = b.Maintain(); err != nil {
		t.Fatal(err)
	}
	bounds, err = b.Offsets("a")
	if err != nil || bounds.Start == 0 || bounds.End != 6 || bounds.Cursor != 6 {
		t.Fatal(bounds, err)
	}
	if _, err = b.ReadAt("a", 0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal(err)
	}
	if r := publish(t, b, "a", nil); r.Sequence != 6 {
		t.Fatal(r)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = Open(testLimits(), 256, o, delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	bounds, err = b.Offsets("a")
	if err != nil || bounds.End != 7 || bounds.Cursor != 6 || bounds.Start == 0 {
		t.Fatal(bounds, err)
	}
}

func TestConcurrentAndQuota(t *testing.T) {
	b := openTest(t, t.TempDir())
	create(t, b, "a")
	const count = 80
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := b.Publish(protocol.PublishRequest{Topic: "a", Data: protocol.MessageData{Body: []byte(fmt.Sprint(i))}})
			if err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	for i := 0; i < count; i++ {
		m, err := consume(b, "a")
		if err != nil || m == nil || m.Receipt.Sequence != uint64(i) {
			t.Fatal(i, m, err)
		}
	}
	l := testLimits()
	l.MaxBytesPerTopic = 300
	l.MaxTotalBytes = 300
	small, err := Open(l, 256, testOptions(t.TempDir()), delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	create(t, small, "a")
	create(t, small, "b")
	publish(t, small, "a", make([]byte, 120))
	req := protocol.PublishRequest{Topic: "a", Data: protocol.MessageData{Body: make([]byte, 120)}}
	if _, err = small.Publish(req); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	req.Topic = "b"
	if _, err = small.Publish(req); !errors.Is(err, ErrBrokerFull) {
		t.Fatal(err)
	}
}

func TestFailureStopsAcknowledgements(t *testing.T) {
	b := openTest(t, t.TempDir())
	create(t, b, "a")
	path := filepath.Join(b.path("a"), "00000000000000000000.log")
	if err := os.Rename(path, path+".broken"); err != nil {
		t.Fatal(err)
	}
	req := protocol.PublishRequest{Topic: "a", Data: protocol.MessageData{Body: []byte("cannot write")}}
	for i := 0; i < 2; i++ {
		r, err := b.Publish(req)
		if !errors.Is(err, ErrStorageUnavailable) || r != (protocol.Receipt{}) {
			t.Fatal(r, err)
		}
	}
}

// Test helper: run in a separate process, bypassing Close and deferred cleanup.
func TestCrashHelper(t *testing.T) {
	dir := os.Getenv("QL_CRASH_DIR")
	if dir == "" {
		return
	}
	if os.Getenv("QL_LOCK_PROBE") == "1" {
		b, err := Open(testLimits(), 256, testOptions(dir), delivary.DefaultOptions())
		if err == nil {
			_ = b.Close()
			os.Exit(22)
		}
		if !strings.Contains(err.Error(), "lock data directory") {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	b, err := Open(testLimits(), 256, testOptions(dir), delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	create(t, b, "crash")
	publish(t, b, "crash", []byte("durable"))
	os.Exit(0)
}

func TestProcessCrashAndLock(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelper$")
	cmd.Env = append(os.Environ(), "QL_CRASH_DIR="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(string(out), err)
	}
	b := openTest(t, dir)
	m, err := b.ReadAt("crash", 0)
	if err != nil || m == nil || string(m.Data.Body) != "durable" {
		t.Fatal(m, err)
	}
	cmd = exec.Command(os.Args[0], "-test.run=^TestCrashHelper$")
	cmd.Env = append(os.Environ(), "QL_CRASH_DIR="+dir, "QL_LOCK_PROBE=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(string(out), err)
	}
}

func BenchmarkSyncPublish(b *testing.B) {
	o := testOptions(b.TempDir())
	o.SegmentBytes = 4 << 20
	o.RetentionAge = 0
	o.RetentionBytes = 4 << 20
	l := testLimits()
	l.MaxMessagesPerTopic = 1000000
	l.MaxBytesPerTopic = 16 << 20
	l.MaxTotalBytes = 64 << 20
	engine, err := Open(l, 4096, o, delivary.DefaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()
	create(b, engine, "bench")
	req := protocol.PublishRequest{Topic: "bench", Data: protocol.MessageData{Body: make([]byte, 1024)}}
	b.SetBytes(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := engine.Publish(req)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if _, err = consume(engine, "bench"); err != nil {
			b.Fatal(err)
		}
		if r.Sequence != uint64(i) {
			b.Fatal(r)
		}
		b.StartTimer()
	}
}

func TestAsyncCursorAndTopicDeletion(t *testing.T) {
	dir := t.TempDir()
	o := testOptions(dir)
	o.SyncMode = "async"
	b, err := Open(testLimits(), 256, o, delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	create(t, b, "a")
	publish(t, b, "a", []byte("async"))
	if m, err := consume(b, "a"); err != nil || m == nil {
		t.Fatal(m, err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = Open(testLimits(), 256, o, delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	bounds, err := b.Offsets("a")
	if err != nil || bounds.Cursor != 1 || bounds.End != 1 {
		t.Fatal(bounds, err)
	}
	if err = b.DeleteTopic("a"); err != nil {
		t.Fatal(err)
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = Open(testLimits(), 256, o, delivary.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err = b.Offsets("a"); !errors.Is(err, ErrTopicNotFOund) {
		t.Fatal(err)
	}
}

func BenchmarkIndexedRead(b *testing.B) {
	o := testOptions(b.TempDir())
	o.SyncMode = "async"
	o.SegmentBytes = 4 << 20
	o.IndexStride = 32
	engine, err := Open(testLimits(), 4096, o, delivary.DefaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()
	create(b, engine, "bench")
	for i := 0; i < 500; i++ {
		publish(b, engine, "bench", make([]byte, 1024))
	}
	b.SetBytes(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := engine.ReadAt("bench", uint64(i%500)); err != nil {
			b.Fatal(err)
		}
	}
}

func TestConcurrentDeletePublish(t *testing.T) {
	b := openTest(t, t.TempDir())
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("race-%d", i)
		create(t, b, name)
		var wg sync.WaitGroup
		wg.Add(2)
		var pubErr, delErr error
		go func() {
			defer wg.Done()
			_, pubErr = b.Publish(protocol.PublishRequest{Topic: name, Data: protocol.MessageData{Body: []byte("x")}})
		}()
		go func() { defer wg.Done(); delErr = b.DeleteTopic(name) }()
		wg.Wait()
		if pubErr == nil {
			if !errors.Is(delErr, ErrTopicNotEmpty) {
				t.Fatal(delErr)
			}
			m, err := consume(b, name)
			if err != nil || m == nil {
				t.Fatal(m, err)
			}
			if err = b.DeleteTopic(name); err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(pubErr, ErrTopicNotFOund) || delErr != nil {
			t.Fatal(pubErr, delErr)
		}
	}
}

// Phase 4 storage regressions now use explicit lease, read and ACK.
func consume(b *Broker, name string) (*protocol.Message, error) {
	owner := protocol.DelivaryToken{1}
	lease, err := b.Claim(owner, name)
	if err != nil || lease == nil {
		return nil, err
	}
	ref := protocol.DelivaryRef{Topic: name, Offset: lease.Offset, Token: lease.Token}
	m, err := b.Readdelivary(owner, ref)
	if err != nil {
		return nil, err
	}
	if err = b.Ack(owner, ref); err != nil {
		return nil, err
	}
	return m, nil
}
