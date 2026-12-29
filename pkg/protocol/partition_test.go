package protocol

import (
	"encoding/binary"
	"testing"
)

func TestPartitionWire(t *testing.T) {
	req := CommitRequest{
		Partition: 3, Topic: "orders", Next: 100, Token: DeliveryToken{9},
	}
	wire, err := EncodeCommit(req)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeCommit(wire)
	if err != nil || decoded != req {
		t.Fatal(decoded, err)
	}
	for i := range wire {
		if _, err := DecodeCommit(wire[:i]); err == nil {
			t.Fatalf("accepted truncated commit at %d", i)
		}
	}

	batch := BatchRequest{Partition: 4, Topic: "orders", Offset: 42, Limit: 10}
	raw, err := EncodeBatchRequest(batch)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeBatchRequest(raw)
	if err != nil || got != batch {
		t.Fatal(got, err)
	}
	batch.Limit = 129
	if _, err := EncodeBatchRequest(batch); err == nil {
		t.Fatal("accepted oversized count")
	}

	receipt := PartitionReceipt{
		Partition: 2,
		Receipt:   Receipt{ID: [16]byte{1}, Sequence: 7, TimestampNS: 100},
	}
	back, err := DecodePartitionReceipt(EncodePartitionReceipt(receipt))
	if err != nil || back != receipt {
		t.Fatal(back, err)
	}
}

func TestDecodeBatch(t *testing.T) {
	b := binary.BigEndian.AppendUint16(nil, 2)
	for offset := uint64(7); offset < 9; offset++ {
		m := &Message{
			Receipt: Receipt{Sequence: offset, TimestampNS: 100},
			Data:    MessageData{Body: []byte{0, 255}},
		}
		raw := EncodeFetch(m)
		b = binary.BigEndian.AppendUint32(b, uint32(len(raw)))
		b = append(b, raw...)
	}
	messages, err := DecodeBatch(b)
	if err != nil || len(messages) != 2 || messages[1].Receipt.Sequence != 8 {
		t.Fatal(messages, err)
	}
	for i := range b {
		if _, err := DecodeBatch(b[:i]); err == nil {
			t.Fatalf("accepted truncated batch at %d", i)
		}
	}
	if _, err := DecodeBatch(append(b, 42)); err == nil {
		t.Fatal("accepted trailing bytes")
	}
}

func FuzzPartitionDecoders(f *testing.F) {
	f.Add([]byte{0})
	b, _ := EncodeCommit(CommitRequest{Partition: 1, Topic: "orders", Next: 2})
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _ = SplitPartition(data)
		_, _ = DecodeCommit(data)
		_, _ = DecodeBatchRequest(data)
		_, _ = DecodeBatch(data)
		_, _ = DecodePartitionReceipt(data)
	})
}
