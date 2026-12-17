package config

import "github.com/Ishan-Gijavanekar/Quoriloom/internal/broker"

type MessagingConfig struct {
	MaxTopics           int   `yaml:"max_topics"`
	MaxMessagesPerTopic int   `yaml:"max_messages_per_topic"`
	MaxBytesPerTopic    int64 `yaml:"max_bytes_per_topic"`
	MaxTotalBytes       int64 `yaml:"max_total_bytes"`
}

func DefaultMessagingConfig() MessagingConfig {
	l := broker.DefaultLimits()
	return MessagingConfig{
		MaxTopics:           l.MaxTopics,
		MaxMessagesPerTopic: l.MaxMessagesPerTopic,
		MaxBytesPerTopic:    l.MaxBytesPerTopic,
		MaxTotalBytes:       l.MaxTotalBytes,
	}
}

func (c MessagingConfig) Limits() broker.Limits {
	return broker.Limits{
		MaxTopics:           c.MaxTopics,
		MaxMessagesPerTopic: c.MaxMessagesPerTopic,
		MaxBytesPerTopic:    c.MaxBytesPerTopic,
		MaxTotalBytes:       c.MaxTotalBytes,
	}
}
