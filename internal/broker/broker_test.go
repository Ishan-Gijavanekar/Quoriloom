package broker

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func mustBroker(t *testing.T, l Limits, p uint32) *Broker {
	t.Helper()
	b, err := New(l, p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func mustCreate(t *testing.T, b *Broker, n string) {
	t.Helper()
	if err := b.CreateTopic(n); err != nil {
		t.Fatal(err)
	}
}
func publish(b *Broker, n string, body []byte) (protocol.Receipt, error) {
	return b.Publish(protocol.PublishRequest{Topic: n, Data: protocol.MessageData{Body: body}})
}
func TestFIFOAndOwnership(t *testing.T) {
	b := mustBroker(t, DefaultLimits(), 1024)
	mustCreate(t, b, "orders")
	if !errors.Is(b.CreateTopic("orders"), ErrTopicExsists) {
		t.Fatal("duplicate topic")
	}
	body := []byte("abc")
	r, err := publish(b, "orders", body)
	if err != nil || r.Sequence != 0 {
		t.Fatal(r, err)
	}
	body[0] = 'z'
	if _, err = publish(b, "orders", []byte("second")); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(b.DeleteTopic("orders"), ErrTopicNotEmpty) {
		t.Fatal("deleted non-empty topic")
	}
	m, err := b.Fetch("orders")
	if err != nil || m == nil || m.Receipt != r || string(m.Data.Body) != "abc" {
		t.Fatal(m, err)
	}
	m, err = b.Fetch("orders")
	if err != nil || m == nil || m.Receipt.Sequence != 1 {
		t.Fatal(m, err)
	}
	m, err = b.Fetch("orders")
	if err != nil || m != nil {
		t.Fatal("expected empty")
	}
	if b.totalBytes != 0 {
		t.Fatal("budget not released")
	}
	if err = b.DeleteTopic("orders"); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Fetch("orders"); !errors.Is(err, ErrTopicNotFOund) {
		t.Fatal(err)
	}
}
func TestCapacity(t *testing.T) {
	b := mustBroker(t, Limits{3, 1, 600, 600}, 1024)
	mustCreate(t, b, "a")
	mustCreate(t, b, "b")
	mustCreate(t, b, "c")
	if !errors.Is(b.CreateTopic("d"), ErrTopicLimit) {
		t.Fatal("topic limit")
	}
	if _, err := publish(b, "a", make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(b, "a", nil); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	if _, err := publish(b, "b", nil); !errors.Is(err, ErrBrokerFull) {
		t.Fatal(err)
	}
	if _, err := b.Fetch("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(b, "b", nil); err != nil {
		t.Fatal(err)
	}
	c := mustBroker(t, Limits{3, 10, 300, 600}, 1024)
	mustCreate(t, c, "a")
	if _, err := publish(c, "a", make([]byte, 37)); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	d := mustBroker(t, DefaultLimits(), 256)
	mustCreate(t, d, "a")
	if _, err := publish(d, "a", make([]byte, 220)); !errors.Is(err, protocol.ErrPayloadTooLarge) {
		t.Fatal(err)
	}
}
func TestConcurrentPublishFetch(t *testing.T) {
	b := mustBroker(t, DefaultLimits(), 1024)
	mustCreate(t, b, "orders")
	const n = 200
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := publish(b, "orders", []byte(fmt.Sprint(i))); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	// Multiple consumers may finish in a different order; verify unique delivery.
	seen := make(map[uint64]bool)
	var mu sync.Mutex
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := b.Fetch("orders")
			if err != nil || m == nil {
				t.Error("missing message", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if seen[m.Receipt.Sequence] {
				t.Error("duplicate sequence")
			}
			seen[m.Receipt.Sequence] = true
		}()
	}
	wg.Wait()
	if len(seen) != n || b.totalBytes != 0 {
		t.Fatal("delivery mismatch")
	}
}
func TestTopicPaginationAndVolatility(t *testing.T) {
	b := mustBroker(t, DefaultLimits(), 256)
	for i := 0; i < 3; i++ {
		mustCreate(t, b, fmt.Sprintf("%d%s", i, strings.Repeat("x", 127)))
	}
	var names []string
	after := ""
	for i := 0; i < 4; i++ {
		page, err := b.ListTopics(protocol.ListRequest{After: after, Limit: 128})
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, page.Names...)
		if len(protocol.EncodeTopicPage(page)) > 256 {
			t.Fatal("page too large")
		}
		if !page.More {
			break
		}
		after = page.Names[len(page.Names)-1]
	}
	if len(names) != 3 {
		t.Fatal(names)
	}
	mustCreate(t, b, "volatile")
	if _, err := publish(b, "volatile", nil); err != nil {
		t.Fatal(err)
	}
	restarted := mustBroker(t, DefaultLimits(), 256)
	if _, err := restarted.Fetch("volatile"); !errors.Is(err, ErrTopicNotFOund) {
		t.Fatal("unexpected persistence")
	}
}

func TestConcurrentTopicDeleteAndPublish(t *testing.T) {
	b := mustBroker(t, DefaultLimits(), 1024)
	for i := 0; i < 100; i++ {
		name := fmt.Sprintf("race-%d", i)
		mustCreate(t, b, name)
		var wg sync.WaitGroup
		wg.Add(2)
		var pubErr, delErr error
		go func() { defer wg.Done(); _, pubErr = publish(b, name, []byte("x")) }()
		go func() { defer wg.Done(); delErr = b.DeleteTopic(name) }()
		wg.Wait()
		if pubErr == nil {
			if !errors.Is(delErr, ErrTopicNotEmpty) {
				t.Fatal("accepted message disappeared", delErr)
			}
			m, err := b.Fetch(name)
			if err != nil || m == nil {
				t.Fatal("missing accepted message", err)
			}
			if err = b.DeleteTopic(name); err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(pubErr, ErrTopicNotFOund) || delErr != nil {
			t.Fatal(pubErr, delErr)
		}
	}
}
