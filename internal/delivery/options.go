package delivery

import (
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/retry"
)

type Options struct {
	Visibility       time.Duration
	MaxInFlight      int
	MaxPerConnection int
	ScanInterval     time.Duration
	Retry            retry.Policy
	MaxDLQBytes      int64
	MaxDLQTotalBytes int64
}

func DefaultOptions() Options {
	return Options{
		Visibility:       30 * time.Second,
		MaxInFlight:      128,
		MaxPerConnection: 8,
		ScanInterval:     time.Second,
		Retry: retry.Policy{
			MaxAttempts: 3,
			Base:        time.Second,
			Max:         30 * time.Second,
			JitterPct:   20,
		},
		MaxDLQBytes:      16 << 20,
		MaxDLQTotalBytes: 128 << 20,
	}
}

func (o Options) Validate() error {
	if o.Visibility < time.Millisecond || o.Visibility > 24*time.Hour || o.MaxInFlight < 1 || o.MaxInFlight > 10000 ||
		o.MaxPerConnection < 1 || o.MaxPerConnection > o.MaxInFlight || o.ScanInterval < time.Millisecond || o.ScanInterval > time.Minute ||
		o.MaxDLQBytes < 1 || o.MaxDLQTotalBytes < o.MaxDLQBytes {
		return fmt.Errorf("invalid delivery options")
	}
	return nil
}
