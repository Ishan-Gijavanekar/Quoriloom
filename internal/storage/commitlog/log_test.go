//go:build linux

package commitlog

import (
	"errors"

	"os"
	"testing"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/record"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func TestSealedCorruptionAndSparseRead(t *testing.T) {
	dir := t.TempDir()
	l, err := Create(dir, 256, 600, 2)
	if err != nil {
		t.Fatal(err)
	}

	for i := uint64(0); i < 20; i++ {
		m := &protocol.Message{
			Receipt: protocol.Receipt{Sequence: i, TimestampNS: time.Now().UnixNano()},
			Data:    protocol.MessageData{Body: make([]byte, 20)},
		}
		b, err := record.Encode(m, 256)
		if err != nil {
			t.Fatal(err)
		}
		if err = l.Append(m, b, true); err != nil {
			t.Fatal(err)
		}
	}

	l, err = Open(dir, 256, 600, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.segments) < 2 {
		t.Fatal("rotation missing")
	}

	for i := uint64(0); i < 20; i++ {
		m, err := l.Read(i)
		if err != nil || m == nil || m.Receipt.Sequence != i {
			t.Fatal(i, m, err)
		}
	}
	// Truncate a sealed segment: never repair it as if it were the active tail.
	s := l.segments[0]
	if err = os.Truncate(s.path, s.size-1); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(dir, 256, 600, 2); err == nil {
		t.Fatal("truncated sealed segment accepted")
	}
}

func TestAgeRetention(t *testing.T) {
	dir := t.TempDir()
	l, err := Create(dir, 256, 300, 2)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()

	for i := uint64(0); i < 4; i++ {
		m := &protocol.Message{
			Receipt: protocol.Receipt{Sequence: i, TimestampNS: now.Add(-2 * time.Hour).UnixNano()},
			Data:    protocol.MessageData{Body: make([]byte, 120)},
		}
		b, err := record.Encode(m, 256)
		if err != nil {
			t.Fatal(err)
		}
		if err = l.Append(m, b, true); err != nil {
			t.Fatal(err)
		}
	}

	if err = l.Retain(0, now, time.Hour, 0); err != nil {
		t.Fatal(err)
	}
	if l.Start() != 0 {
		t.Fatal("pending segment deleted")
	}
	if err = l.Retain(4, now, time.Hour, 0); err != nil {
		t.Fatal(err)
	}
	if l.Start() == 0 || l.End() != 4 {
		t.Fatal(l.Start(), l.End())
	}
	if _, err = l.Read(0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal(err)
	}
}
