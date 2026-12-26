package protocol

import (
	"bytes"
	"strings"
	"testing"
)

func TestDeliveryWire(t *testing.T) {
	ref := DelivaryRef{Topic: strings.Repeat("a", 128), Offset: 42, Token: DelivaryToken{9}}
	raw, err := EncodeNack(ref, strings.Repeat("x", 96))
	if err != nil || len(raw) > 256 {
		t.Fatal(len(raw), err)
	}
	back, reason, err := DecodeNack(raw)
	if err != nil || back != ref || len(reason) != 96 {
		t.Fatal(back, reason, err)
	}
	for i := 0; i < len(raw); i++ {
		if _, _, err := DecodeNack(raw[:i]); err == nil {
			t.Fatal("accepted truncated nack", i)
		}
	}

	l := &Lease{Offset: 42, Token: ref.Token, Attempt: 3, DeadlineNS: 123456}
	decoded, err := DecodeLease(EncodeLease(l))
	if err != nil || decoded == nil || *decoded != *l {
		t.Fatal(decoded, err)
	}
	info := &DeadLetterInfo{
		Offset: 42, MessageID: [16]byte{1}, Attempts: 3,
		FailedNS: 123, TransferID: [32]byte{2}, Reason: "failure",
	}
	parsed, err := DecodeDeadLetterInfo(EncodeDeadLetterInfo(info))
	if err != nil || parsed == nil || *parsed != *info {
		t.Fatal(parsed, err)
	}
	for _, raw := range [][]byte{nil, {1}, bytes.Repeat([]byte{0xff}, 200)} {
		if _, err := DecodeLease(raw); err == nil {
			t.Fatal("accepted invalid lease")
		}
	}
}

func FuzzDeliveryDecoders(f *testing.F) {
	f.Add([]byte{0})
	raw, _ := EncodeNack(DelivaryRef{Topic: "orders", Token: DelivaryToken{1}}, "failure")
	f.Add(raw)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeLease(data)
		_, _ = DecodeDelivaryRef(data)
		_, _, _ = DecodeNack(data)
		_, _ = DecodeDeadLetterInfo(data)
	})
}
