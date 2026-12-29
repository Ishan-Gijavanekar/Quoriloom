package config

import "github.com/Ishan-Gijavanekar/Quoriloom/internal/partition"

type PartitionConfig struct {
	MaxPerTopic uint32 `yaml:"max_partitions_per_topic"`
	MaxTotal    uint32 `yaml:"max_total_partitions"`
}

func DefaultPartitionConfig() PartitionConfig {
	defaults := partition.DefaultOptions()
	return PartitionConfig{
		MaxPerTopic: defaults.MaxPerTopic,
		MaxTotal:    defaults.MaxTotal,
	}
}

func (c PartitionConfig) Options() (partition.Options, error) {
	options := partition.Options{
		MaxPerTopic: c.MaxPerTopic,
		MaxTotal:    c.MaxTotal,
	}
	return options, options.Validate()
}
