package protocol

import (
	"bytes"
	"testing"
)

func TestMessagingPayload(t *testing.T) {
	req := PublishRequest{Topic: "orders", Data: MessageData{Key: []byte{0, 255}, Headers: []Header{{Name: "format", Value: []byte{0, 1}}}, Body: []byte{0, 255, 3}}}
	b, err := EncodePublish(req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePublish(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Topic != req.Topic || !bytes.Equal(got.Data.Key, req.Data.Key) || !bytes.Equal(got.Data.Body, req.Data.Body) || len(got.Data.Headers) != 1 || !bytes.Equal(got.Data.Headers[0].Value, req.Data.Headers[0].Value) {
		t.Fatal("metadata mismatch")
	}
	for i := 0; i < len(b); i++ {
		if _, err := DecodePublish(b[:i]); err == nil {
			t.Fatalf("accepted truncated payload at %d", i)
		}
	}
	if _, err := DecodePublish(append(b, 0)); err == nil {
		t.Fatal("accepted trailing bytes")
	}
	m := &Message{Receipt: Receipt{ID: [16]byte{1}, Sequence: 3, TimestampNS: 42}, Data: req.Data}
	decoded, err := DecodeFetch(EncodeFetch(m))
	if err != nil || decoded == nil || decoded.Receipt != m.Receipt || !bytes.Equal(decoded.Data.Body, m.Data.Body) {
		t.Fatalf("fetch roundtrip: %v", err)
	}
	empty, err := DecodeFetch([]byte{0})
	if err != nil || empty != nil {
		t.Fatal("empty result not preserved")
	}
	zero, err := DecodeFetch(EncodeFetch(&Message{}))
	if err != nil || zero == nil {
		t.Fatal("empty body confused with empty queue")
	}
	for _, name := range []string{"", "a/b", "..", "a b"} {
		if _, err := EncodeTopic(name); err == nil {
			t.Fatalf("accepted name %q", name)
		}
	}
	if _, err := EncodePublish(PublishRequest{Topic: "a", Data: MessageData{Headers: []Header{{Name: "x"}, {Name: "x"}}}}); err == nil {
		t.Fatal("duplicate header accepted")
	}
}
func FuzzDecodeMessaging(f *testing.F) {
	b, _ := EncodePublish(PublishRequest{Topic: "orders", Data: MessageData{Body: []byte("seed")}})
	f.Add(b)
	f.Add([]byte{255, 255})
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = DecodePublish(b)
		_, _ = DecodeFetch(b)
		_, _ = DecodeTopic(b)
		_, _ = DecodeListRequest(b)
		_, _ = DecodeTopicPage(b)
	})
}
