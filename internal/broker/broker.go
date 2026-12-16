package broker

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/message"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/topic"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var (
	ErrTopicExsists  = errors.New("topic already exsists")
	ErrTopicNotFOund = errors.New("topic not found")
	ErrTopicNotEmpty = errors.New("topic is not empty")
	ErrQueueFull     = errors.New("topic queue capacity reached")
	ErrBrokerFull    = errors.New("broker message budget exhausted")
	ErrTopicLimit    = errors.New("broker topic limit reached")
)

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
		l.MaxMessagesPerTopic < 256 || l.MaxTotalBytes < l.MaxBytesPerTopic {
		return fmt.Errorf("Invalid messaging limits")
	}
	return nil
}

type Broker struct {
	mu         sync.Mutex
	topics     map[string]*topic.Topic
	Limits     Limits
	totalBytes int64
	maxPayload uint32
}

func New(l Limits, maxPayload uint32) (*Broker, error) {
	if err := l.Validate(); err != nil {
		return nil, err
	}
	if maxPayload < 256 || maxPayload > protocol.AbsoluteMaxPayloadSize {
		return nil, protocol.ErrInvalidPayloadLimit
	}
	return &Broker{
		topics:     make(map[string]*topic.Topic),
		Limits:     l,
		maxPayload: maxPayload,
	}, nil
}

func (b *Broker) MaxPayload() uint32 {
	return b.maxPayload
}

func (b *Broker) CreateTopic(name string) error {
	if err := protocol.ValidateTopic(name); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, ok := b.topics[name]; ok {
		return ErrTopicExsists
	}
	if len(b.topics) > b.Limits.MaxTopics {
		return ErrTopicLimit
	}
	b.topics[name] = &topic.Topic{}
	return nil
}

func (b *Broker) DeleteTopic(name string) error {
	if err := protocol.ValidateTopic(name); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.topics[name]
	if !ok {
		return ErrTopicNotFOund
	}
	if t.Queue.Len() != 0 {
		return ErrTopicNotEmpty
	}
	delete(b.topics, name)
	return nil
}

func (b *Broker) ListTopics(r protocol.ListRequest) (protocol.TopicPage, error) {
	if _, err := protocol.EncodeListRequest(r); err != nil {
		return protocol.TopicPage{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		if name > r.After {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	page := protocol.TopicPage{}
	size := 3
	for _, name := range names {
		if len(page.Names) > int(r.Limit) || size+2+len(name) > int(b.maxPayload) {
			page.More = true
			break
		}
		page.Names = append(page.Names, name)
		size += 2 + len(name)
	}

	return page, nil
}

func (b *Broker) Publish(r protocol.PublishRequest) (protocol.Receipt, error) {
	if err := protocol.ValidateTopic(r.Topic); err != nil {
		return protocol.Receipt{}, err
	}
	if err := protocol.ValidateData(r.Data); err != nil {
		return protocol.Receipt{}, err
	}

	size := protocol.DataSize(r.Data)
	if size+2+len(r.Topic) > int(b.maxPayload) || size+protocol.FetchOverhead > int(b.maxPayload) {
		return protocol.Receipt{}, protocol.ErrPayloadTooLarge
	}
	cost := message.Cost(r.Data)
	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.topics[r.Topic]
	if !ok {
		return protocol.Receipt{}, ErrTopicNotFOund
	}
	if t.Queue.Len() > b.Limits.MaxMessagesPerTopic || cost > b.Limits.MaxBytesPerTopic-t.Queue.Bytes() {
		return protocol.Receipt{}, ErrQueueFull
	}
	if cost > b.Limits.MaxBytesPerTopic-b.totalBytes {
		return protocol.Receipt{}, ErrBrokerFull
	}
	if t.NextSequence == math.MaxInt64 {
		return protocol.Receipt{}, fmt.Errorf("topic sequence exhausted")
	}

	receipt := protocol.Receipt{
		Sequence:    t.NextSequence,
		TimestampNS: time.Now().UnixNano(),
	}
	if _, err := rand.Read(receipt.ID[:]); err != nil {
		return protocol.Receipt{}, fmt.Errorf("generate message ID: %w", err)
	}
	t.Queue.Push(message.Record{
		Receipt: receipt,
		Data:    message.CopyData(r.Data),
		Cost:    cost,
	})
	t.NextSequence++
	b.totalBytes += cost
	return receipt, nil
}

func (b *Broker) Fetch(name string) (*protocol.Message, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFOund
	}
	r, ok := t.Queue.Pop()
	if !ok {
		return nil, nil
	}
	b.totalBytes -= r.Cost
	return &protocol.Message{Receipt: r.Receipt, Data: r.Data}, nil
}
