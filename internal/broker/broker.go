package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/partition"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/record"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/commitlog"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var (
	ErrTopicExists        = errors.New("topic already exists")
	ErrTopicNotFound      = errors.New("topic not found")
	ErrTopicNotEmpty      = errors.New("topic has pending messages or retained dead letters")
	ErrQueueFull          = errors.New("topic count or retained-byte limit reached")
	ErrBrokerFull         = errors.New("broker retained-log quota reached")
	ErrTopicLimit         = errors.New("broker topic limit reached")
	ErrStorageUnavailable = errors.New("storage unavailable; restart and inspect data")
	ErrLowDisk            = errors.New("filesystem free-space reserve reached")
	ErrOffsetOutOfRange   = commitlog.ErrOffsetOutOfRange
	ErrClosed             = errors.New("broker closed")
	ErrInvalidPartition   = errors.New("invalid partition ID")
	ErrPartitionRequired  = errors.New("partition-aware operation required")
	ErrPartitionLimit     = errors.New("partition limit reached")
	ErrInvalidCommit      = errors.New("offset commit must match current progress or acknowledge current lease")
	ErrBatchTooSmall      = errors.New("record cannot fit batch response; use READ_AT")
)

type storedTopic struct {
	dir   string
	log   *commitlog.Log
	state delivery.State
	dead  *dlq.Store
	name  string
	id    uint32
	// Populated only for the registry entry (partition zero).
	parts []*storedTopic
	next  uint32
}

type Broker struct {
	mu               sync.Mutex
	topics           map[string]*storedTopic
	limits           Limits
	maxPayload       uint32
	options          storage.Options
	deliveryOptions  delivery.Options
	partitionOptions partition.Options
	lock             *os.File
	failed           error
	closed           bool
}

// Open retains the Phase 5 signature with default partition limits.
func Open(l Limits, max uint32, o storage.Options, d delivery.Options) (*Broker, error) {
	return OpenPartitioned(l, max, o, d, partition.DefaultOptions())
}

func OpenPartitioned(l Limits, max uint32, o storage.Options, d delivery.Options, p partition.Options) (*Broker, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if err := l.Validate(); err != nil {
		return nil, err
	}
	if max < 256 || max > protocol.AbsoluteMaxPayloadSize {
		return nil, protocol.ErrInvalidPayloadLimit
	}
	if err := o.Validate(max); err != nil {
		return nil, err
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	if o.SegmentBytes > l.MaxBytesPerTopic || o.RetentionBytes > l.MaxBytesPerTopic {
		return nil, fmt.Errorf("segment or retention target exceeds topic quota")
	}
	root, err := filepath.Abs(o.Directory)
	if err != nil {
		return nil, err
	}
	o.Directory = root
	lock, err := metadata.Lock(root)
	if err != nil {
		return nil, err
	}
	b := &Broker{
		topics:           make(map[string]*storedTopic),
		limits:           l,
		maxPayload:       max,
		options:          o,
		deliveryOptions:  d,
		partitionOptions: p,
		lock:             lock,
	}
	if err = b.recover(); err != nil {
		_ = lock.Close()
		return nil, err
	}
	// No TCP owner survives a broker restart. Expire all recovered leases.
	for _, t := range b.allPartitions() {
		if t.state.Status == delivery.InFlight {
			if err = b.markFailure(t, time.Now(), "broker restarted"); err != nil {
				_ = lock.Close()
				return nil, err
			}
		}
	}
	if err = b.maintainDeliveries(time.Now()); err != nil {
		_ = lock.Close()
		return nil, err
	}
	return b, nil
}

func (b *Broker) path(name string) string {
	return filepath.Join(b.options.Directory, "t-"+hex.EncodeToString([]byte(name)))
}

func (b *Broker) recover() error {
	entries, err := os.ReadDir(b.options.Directory)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		p := filepath.Join(b.options.Directory, n)
		if n == ".lock" {
			continue
		}
		if strings.HasPrefix(n, ".pending-") || strings.HasPrefix(n, ".deleted-") {
			if !e.IsDir() {
				return fmt.Errorf("invalid temporary topic directory %s", n)
			}
			if err = os.RemoveAll(p); err != nil {
				return err
			}
			if err = metadata.SyncDir(b.options.Directory); err != nil {
				return err
			}
			continue
		}
		if !e.IsDir() || !strings.HasPrefix(n, "t-") {
			return fmt.Errorf("unexpected storage entry %s", n)
		}
		raw, err := hex.DecodeString(strings.TrimPrefix(n, "t-"))
		if err != nil {
			return err
		}
		name := string(raw)
		if protocol.ValidateTopic(name) != nil || b.path(name) != p {
			return fmt.Errorf("invalid stored topic %s", n)
		}
		count, legacy, err := partition.Load(p)
		if err != nil {
			return fmt.Errorf("recover topic %s: %w", name, err)
		}
		if count > b.partitionOptions.MaxPerTopic ||
			uint32(len(b.allPartitions()))+count > b.partitionOptions.MaxTotal {
			return ErrPartitionLimit
		}
		if err = partition.ValidateLayout(p, count); err != nil {
			return err
		}
		root, err := b.openTopic(name, p, count)
		if err != nil {
			return err
		}
		if legacy {
			if err = partition.Save(p, 1); err != nil {
				return err
			}
		}
		b.topics[name] = root
	}
	return nil
}

func (b *Broker) MaxPayload() uint32 { return b.maxPayload }
func (b *Broker) ready() error {
	if b.closed {
		return ErrClosed
	}
	if b.failed != nil {
		return fmt.Errorf("%w: %v", ErrStorageUnavailable, b.failed)
	}
	return nil
}

func (b *Broker) fail(err error) error {
	if b.failed == nil {
		b.failed = err
	}
	return fmt.Errorf("%w: %v", ErrStorageUnavailable, err)
}

func (b *Broker) checkSpace(n int64) error {
	ok, err := metadata.HasFreeSpace(b.options.Directory, b.options.MinFreeBytes, n)
	if err != nil {
		return b.fail(err)
	}
	if !ok {
		return ErrLowDisk
	}
	return nil
}

func (b *Broker) CreateTopic(name string) error {
	return b.CreatePartitionedTopic(name, 1)
}

func (b *Broker) CreatePartitionedTopic(name string, count uint32) error {
	if err := protocol.ValidateTopic(name); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	if _, ok := b.topics[name]; ok {
		return ErrTopicExists
	}
	if len(b.topics) >= b.limits.MaxTopics {
		return ErrTopicLimit
	}
	if count == 0 || count > b.partitionOptions.MaxPerTopic ||
		uint32(len(b.allPartitions()))+count > b.partitionOptions.MaxTotal {
		return ErrPartitionLimit
	}
	if err := b.checkSpace(int64(count) * 8192); err != nil {
		return err
	}
	temp, err := os.MkdirTemp(b.options.Directory, ".pending-")
	if err != nil {
		return b.fail(err)
	}
	if count > 1 {
		if err := os.Mkdir(filepath.Join(temp, "partitions"), 0700); err != nil {
			return b.fail(err)
		}
	}
	for id := uint32(0); id < count; id++ {
		dir := partition.Dir(temp, id)
		if id != 0 {
			if err := os.Mkdir(dir, 0700); err != nil {
				return b.fail(err)
			}
		}
		if err := b.createPartition(name, dir, id); err != nil {
			return b.fail(err)
		}
	}
	if count > 1 {
		if err := metadata.SyncDir(filepath.Join(temp, "partitions")); err != nil {
			return b.fail(err)
		}
	}
	if err := partition.Save(temp, count); err != nil {
		return b.fail(err)
	}
	path := b.path(name)
	if err = os.Rename(temp, path); err != nil {
		return b.fail(err)
	}
	if err = metadata.SyncDir(b.options.Directory); err != nil {
		return b.fail(err)
	}
	root, err := b.openTopic(name, path, count)
	if err != nil {
		return b.fail(err)
	}
	b.topics[name] = root
	return nil
}

func (b *Broker) DeleteTopic(name string) error {
	if err := protocol.ValidateTopic(name); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	t, ok := b.topics[name]
	if !ok {
		return ErrTopicNotFound
	}
	for _, p := range t.parts {
		if p.state.Cursor != p.log.End() || p.dead.Bytes() != 0 {
			return ErrTopicNotEmpty
		}
	}
	// Rename first; after syncing the parent the topic is durably absent.
	tomb := filepath.Join(b.options.Directory, ".deleted-"+hex.EncodeToString([]byte(name)))
	if err := os.Rename(t.dir, tomb); err != nil {
		return b.fail(err)
	}
	if err := metadata.SyncDir(b.options.Directory); err != nil {
		return b.fail(err)
	}
	delete(b.topics, name)
	if err := os.RemoveAll(tomb); err != nil {
		return b.fail(err)
	}
	if err := metadata.SyncDir(b.options.Directory); err != nil {
		return b.fail(err)
	}
	return nil
}

func (b *Broker) retain(now time.Time) error {
	for _, t := range b.allPartitions() {
		if err := t.log.Retain(t.state.Cursor, now, b.options.RetentionAge, b.options.RetentionBytes); err != nil {
			return b.fail(err)
		}
	}
	return nil
}

func (b *Broker) Maintain() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	if err := b.maintainDeliveries(time.Now()); err != nil {
		return err
	}
	return b.retain(time.Now())
}

func (b *Broker) RunMaintenance(ctx context.Context, report func(error)) {
	ticker := time.NewTicker(min(b.options.MaintenanceInterval, b.deliveryOptions.ScanInterval))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.Maintain(); err != nil {
				report(err)
				return
			}
		}
	}
}

func (b *Broker) Publish(r protocol.PublishRequest) (protocol.Receipt, error) {
	receipt, err := b.publishPartition(r, 0, true)
	return receipt.Receipt, err
}

func (b *Broker) PublishPartition(r protocol.PublishRequest, selector uint32) (protocol.PartitionReceipt, error) {
	return b.publishPartition(r, selector, false)
}

func (b *Broker) publishPartition(r protocol.PublishRequest, selector uint32, legacy bool) (protocol.PartitionReceipt, error) {
	if err := protocol.ValidateTopic(r.Topic); err != nil {
		return protocol.PartitionReceipt{}, err
	}
	if err := protocol.ValidateData(r.Data); err != nil {
		return protocol.PartitionReceipt{}, err
	}
	size := protocol.DataSize(r.Data)
	prefix := 0
	if !legacy {
		prefix = 4
	}
	if size+2+len(r.Topic)+prefix > int(b.maxPayload) ||
		size+protocol.FetchOverhead > int(b.maxPayload) {
		return protocol.PartitionReceipt{}, protocol.ErrPayloadTooLarge
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return protocol.PartitionReceipt{}, err
	}
	root, ok := b.topics[r.Topic]
	if !ok {
		return protocol.PartitionReceipt{}, ErrTopicNotFound
	}
	count := uint32(len(root.parts))
	if legacy && count != 1 {
		return protocol.PartitionReceipt{}, ErrPartitionRequired
	}
	id := selector
	unkeyed := selector == protocol.AutoPartition && len(r.Data.Key) == 0
	if selector == protocol.AutoPartition {
		if unkeyed {
			id = root.next
		} else {
			id = partition.Key(r.Data.Key, count)
		}
	}
	if id >= count {
		return protocol.PartitionReceipt{}, ErrInvalidPartition
	}
	t := root.parts[id]
	if err := b.retain(time.Now()); err != nil {
		return protocol.PartitionReceipt{}, err
	}
	pending := uint64(b.limits.MaxMessagesPerTopic)
	for _, p := range root.parts {
		n := p.log.End() - p.state.Cursor
		if n >= pending {
			return protocol.PartitionReceipt{}, ErrQueueFull
		}
		pending -= n
	}
	if pending == 0 {
		return protocol.PartitionReceipt{}, ErrQueueFull
	}
	if t.log.End() == math.MaxUint64 {
		return protocol.PartitionReceipt{}, fmt.Errorf("sequence exhausted")
	}
	receipt := protocol.Receipt{Sequence: t.log.End(), TimestampNS: time.Now().UnixNano()}
	if _, err := rand.Read(receipt.ID[:]); err != nil {
		return protocol.PartitionReceipt{}, err
	}
	m := &protocol.Message{Receipt: receipt, Data: r.Data}
	encoded, err := record.Encode(m, int32(b.maxPayload))
	if err != nil {
		return protocol.PartitionReceipt{}, err
	}
	n := int64(len(encoded))
	topicRemaining := b.limits.MaxBytesPerTopic
	for _, p := range root.parts {
		if p.log.Bytes() > topicRemaining {
			return protocol.PartitionReceipt{}, ErrQueueFull
		}
		topicRemaining -= p.log.Bytes()
	}
	if n > topicRemaining {
		return protocol.PartitionReceipt{}, ErrQueueFull
	}
	remaining := b.limits.MaxTotalBytes
	for _, other := range b.allPartitions() {
		if other.log.Bytes() > remaining {
			return protocol.PartitionReceipt{}, ErrBrokerFull
		}
		remaining -= other.log.Bytes()
	}
	if n > remaining {
		return protocol.PartitionReceipt{}, ErrBrokerFull
	}
	if err = b.checkSpace(n + 4096); err != nil {
		return protocol.PartitionReceipt{}, err
	}
	if err = t.log.Append(m, encoded, b.options.SyncMode == "sync"); err != nil {
		return protocol.PartitionReceipt{}, b.fail(err)
	}
	if unkeyed {
		root.next = (id + 1) % count
	}
	return protocol.PartitionReceipt{Partition: id, Receipt: receipt}, nil
}

func (b *Broker) ReadAt(name string, offset uint64) (*protocol.Message, error) {
	return b.readAt(name, -1, offset)
}

func (b *Broker) ReadPartitionAt(name string, id uint32, offset uint64) (*protocol.Message, error) {
	return b.readAt(name, int64(id), offset)
}

func (b *Broker) readAt(name string, id int64, offset uint64) (*protocol.Message, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, err := b.resolve(name, id)
	if err != nil {
		return nil, err
	}
	m, err := t.log.Read(offset)
	if errors.Is(err, commitlog.ErrOffsetOutOfRange) {
		return nil, err
	}
	if err != nil {
		return nil, b.fail(err)
	}
	return m, nil
}

func (b *Broker) Offsets(name string) (protocol.Offsets, error) {
	return b.offsets(name, -1)
}

func (b *Broker) PartitionOffsets(name string, id uint32) (protocol.Offsets, error) {
	return b.offsets(name, int64(id))
}

func (b *Broker) offsets(name string, id int64) (protocol.Offsets, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return protocol.Offsets{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return protocol.Offsets{}, err
	}
	t, err := b.resolve(name, id)
	if err != nil {
		return protocol.Offsets{}, err
	}
	return protocol.Offsets{Start: t.log.Start(), End: t.log.End(), Cursor: t.state.Cursor}, nil
}

func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	var result error
	if b.failed != nil {
		result = b.failed
	} else {
		for _, t := range b.allPartitions() {
			result = errors.Join(result, t.log.Sync())
		}
	}
	return errors.Join(result, b.lock.Close())
}
