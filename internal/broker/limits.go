package broker

import "fmt"

type Limits struct {
	MaxTopics           int
	MaxMessagesPerTopic int
	MaxBytesPerTopic    int64
	MaxTotalBytes       int64
}

func DefaultLimits() Limits {
	return Limits{
		MaxTopics:           128,
		MaxMessagesPerTopic: 10000,
		MaxBytesPerTopic:    16 * 1024 * 1024,
		MaxTotalBytes:       128 * 1024 * 1024,
	}
}

func (l Limits) Validate() error {
	if l.MaxTopics < 1 || l.MaxTopics > 10000 || l.MaxMessagesPerTopic < 1 || l.MaxMessagesPerTopic > 1000000 ||
		l.MaxBytesPerTopic < 256 || l.MaxTotalBytes < l.MaxBytesPerTopic {
		return fmt.Errorf("Invalid messaging limits")
	}
	return nil
}
