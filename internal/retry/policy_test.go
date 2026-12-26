package retry

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	p := Policy{MaxAttempts: 5, Base: time.Second, Max: 5 * time.Second}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second}
	for i, d := range want {
		if got := p.Delay(uint32(i + 1)); got != d {
			t.Fatal(got, d)
		}
	}
	p.JitterPct = 20
	for i := 0; i < 100; i++ {
		d := p.Delay(3)
		if d < 3200*time.Millisecond || d > 4*time.Second {
			t.Fatal(d)
		}
	}
}
