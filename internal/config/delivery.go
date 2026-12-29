package config

import (
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/retry"
)

type DeliveryConfig struct {
	VisibilityMS     int64  `yaml:"visibility_ms"`
	MaxInFlight      int    `yaml:"max_in_flight"`
	MaxPerConnection int    `yaml:"max_per_connection"`
	ScanIntervalMS   int64  `yaml:"scan_interval_ms"`
	MaxAttempts      uint32 `yaml:"max_attempts"`
	RetryBaseMS      int64  `yaml:"retry_base_ms"`
	RetryMaxMS       int64  `yaml:"retry_max_ms"`
	JitterPct        int    `yaml:"jitter_pct"`
	MaxDLQBytes      int64  `yaml:"max_dlq_bytes_per_topic"`
	MaxDLQTotalBytes int64  `yaml:"max_dlq_total_bytes"`
}

func DefaultDeliveryConfig() DeliveryConfig {
	o := delivery.DefaultOptions()
	return DeliveryConfig{
		VisibilityMS:     o.Visibility.Milliseconds(),
		MaxInFlight:      o.MaxInFlight,
		MaxPerConnection: o.MaxPerConnection,
		ScanIntervalMS:   o.ScanInterval.Milliseconds(),
		MaxAttempts:      o.Retry.MaxAttempts,
		RetryBaseMS:      o.Retry.Base.Milliseconds(),
		RetryMaxMS:       o.Retry.Max.Milliseconds(),
		JitterPct:        o.Retry.JitterPct,
		MaxDLQBytes:      o.MaxDLQBytes,
		MaxDLQTotalBytes: o.MaxDLQTotalBytes,
	}
}

func (c DeliveryConfig) Options() (delivery.Options, error) {
	for _, ms := range []int64{c.VisibilityMS, c.ScanIntervalMS, c.RetryBaseMS, c.RetryMaxMS} {
		if ms < 1 || ms > 86400000 {
			return delivery.Options{}, fmt.Errorf("invalid delivery duration")
		}
	}
	o := delivery.Options{
		Visibility:       time.Duration(c.VisibilityMS) * time.Millisecond,
		MaxInFlight:      c.MaxInFlight,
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
