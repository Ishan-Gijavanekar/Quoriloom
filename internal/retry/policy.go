package retry

import (
	"fmt"
	"math/rand"
	"time"
)

type Policy struct {
	MaxAttempts uint32
	Base        time.Duration
	Max         time.Duration
	JitterPct   int
}

func (p Policy) Validate() error {
	if p.MaxAttempts < 1 || p.MaxAttempts > 100 || p.Base < time.Microsecond || p.Max < p.Base || p.Max > 24*time.Hour ||
		p.JitterPct < 0 || p.JitterPct > 100 {
		return fmt.Errorf("invalid retry policy")
	}
	return nil
}

func (p Policy) Delay(attempt uint32) time.Duration {
	d := p.Base
	for i := uint32(1); i < attempt && d < p.Max; i++ {
		if d > p.Max/2 {
			d = p.Max
		} else {
			d *= 2
		}
	}
	spread := int64(d) * int64(p.JitterPct) / 100
	if spread > 0 {
		d -= time.Duration(rand.Int63n(spread + 1))
	}
	if d < time.Millisecond {
		d = time.Microsecond
	}
	return d
}
