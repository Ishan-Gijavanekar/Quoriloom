package config

import (
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivary"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/retry"
)

type DelivaryConfig struct {
	VisiblityMS      int64  `yaml:"visiblity_ms"`
	MaxInDlight      int    `yaml:"max_in_flight"`
	MaxPerConnection int    `yaml:"max_per_connection"`
	ScanIntervalMS   int64  `yaml:"scan_interval_ms"`
	MaxAttempts      uint32 `yaml:"max_attempts"`
	RetryBaseMS      int64  `yaml:"retry_base_ms"`
	RetryMaxMS       int64  `yaml:"retry_max_ms"`
	JitterPct        int    `yaml:"jitter_pct"`
	MaxDLQBytes      int64  `yaml:"max_dlq_byter_per_topic"`
	MaxDLQTotalBytes int64  `yaml:"max_dlq_total_bytes"`
}

func DefaultDelivaryConfig() DelivaryConfig {
	o := delivary.DefaultOptions()
	return DelivaryConfig{
		VisiblityMS:      o.Visiblity.Milliseconds(),
		MaxInDlight:      o.MaxInFlight,
		MaxPerConnection: o.MaxPerConnection,
		ScanIntervalMS:   o.ScanInterval.Milliseconds(),
		MaxAttempts:      o.Retry.MaxAttempts,
		RetryBaseMS:      o.Retry.Base.Milliseconds(),
		RetryMaxMS:       o.Retry.Base.Milliseconds(),
		JitterPct:        o.Retry.JitterPct,
		MaxDLQBytes:      o.MaxDLQBytes,
		MaxDLQTotalBytes: o.MaxDLQTotalBytes,
	}
}

func (c DelivaryConfig) Options() (delivary.Options, error) {
	for _, ms := range []int64{c.VisiblityMS, c.ScanIntervalMS, c.RetryBaseMS, c.RetryMaxMS} {
		if ms < 1 || ms > 86400000 {
			return delivary.Options{}, fmt.Errorf("invalid delivary duration")
		}
	}
	o := delivary.Options{
		Visiblity:        time.Duration(c.VisiblityMS) * time.Millisecond,
		MaxInFlight:      c.MaxInDlight,
		MaxPerConnection: c.MaxPerConnection,
		ScanInterval:     time.Duration(c.ScanIntervalMS) * time.Millisecond,
		Retry: retry.Policy{
			MaxAttempts: c.MaxAttempts,
			Base:        time.Duration(c.RetryBaseMS) * time.Millisecond,
			Max:         time.Duration(c.RetryMaxMS) * time.Millisecond,
			JitterPct:   c.JitterPct,
		},
		MaxDLQBytes:      c.MaxDLQBytes,
		MaxDLQTotalBytes: c.MaxDLQTotalBytes,
	}
	return o, o.Validate()
}
