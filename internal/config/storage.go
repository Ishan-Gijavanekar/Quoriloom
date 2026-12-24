package config

type StorageConfig struct {
	Directory           string `yaml:"directory"`
	SyncMode            string `yaml:"sync_mode"`
	SegmentBytes        int64  `yaml:"segment_bytes"`
	IndexStride         uint64 `yaml:"index_stride"`
	RetentionSeconds    int64  `yaml:"retention_seconds"`
	retentionBytes      int64  `yaml:"retention_bytes"`
	MinFreeBytes        int64  `yaml:"min_free_bytes"`
	MaintainanceSeconds int64  `yaml:"maintainance_seconds"`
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
