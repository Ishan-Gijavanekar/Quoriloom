package config

import (
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage"
)

type StorageConfig struct {
	Directory          string `yaml:"directory"`
	SyncMode           string `yaml:"sync_mode"`
	SegmentBytes       int64  `yaml:"segment_bytes"`
	IndexStride        uint64 `yaml:"index_stride"`
	RetentionSeconds   int64  `yaml:"retention_seconds"`
	RetentionBytes     int64  `yaml:"retention_bytes"`
	MinFreeBytes       int64  `yaml:"min_free_bytes"`
	MaintenanceSeconds int64  `yaml:"maintenance_seconds"`
}

func DefaultStorageConfig() StorageConfig {
	return StorageConfig{
		"data", "sync",
		4 * 1024 * 1024,
		64,
		86400,
		8 * 1024 * 1024,
		64 * 1024 * 1024,
		30,
	}
}

func (c StorageConfig) Options(max uint32) (storage.Options, error) {
	if c.RetentionSeconds < 0 || c.RetentionSeconds > 315360000 || c.MaintenanceSeconds < 1 || c.MaintenanceSeconds > 86400 {
		return storage.Options{}, fmt.Errorf("invalid storage durations")
	}

	o := storage.Options{
		Directory:           c.Directory,
		SyncMode:            c.SyncMode,
		SegmentBytes:        c.SegmentBytes,
		IndexStride:         int64(c.IndexStride),
		RetentionAge:        time.Duration(c.RetentionSeconds) * time.Second,
		RetentionBytes:      c.RetentionBytes,
		MinFreeBytes:        c.MinFreeBytes,
		MaintenanceInterval: time.Duration(c.MaintenanceSeconds) * time.Second,
	}
	return o, o.Validate(max)
}
