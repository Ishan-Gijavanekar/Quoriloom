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

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivary"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/record"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/commitlog"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var (
	ErrTopicExsists       = errors.New("topic already exsists")
	ErrTopicNotFOund      = errors.New("topic not found")
	ErrTopicNotEmpty      = errors.New("topic is not empty")
	ErrQueueFull          = errors.New("topic queue capacity reached")
	ErrBrokerFull         = errors.New("broker message budget exhausted")
	ErrTopicLimit         = errors.New("broker topic limit reached")
	ErrStorageUnavailable = errors.New("storage unavailable, restart and inspect")
	ErrLowDisk            = errors.New("filesystem free-space reverse reached")
	ErrOffsetOutOfRange   = commitlog.ErrOffsetOutOfRange
	ErrClosed             = errors.New("broker closed")
)

type storedTopic struct {
	dir    string
	log    *commitlog.Log
	cursor int64
	state  delivary.State
	dead   *dlq.Store
}

type Broker struct {
	mu              sync.Mutex
	topics          map[string]*storedTopic
	limits          Limits
	totalBytes      int64
	maxPayload      uint32
	options         storage.Options
	delivaryOptions delivary.Options
	lock            *os.File
	failed          error
	closed          bool
}

func Open(l Limits, max uint32, o storage.Options, d delivary.Options) (*Broker, error) {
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
		topics:          make(map[string]*storedTopic),
		limits:          l,
		maxPayload:      max,
		options:         o,
		delivaryOptions: d,
		lock:            lock,
	}
	if err := b.recover(); err != nil {
		_ = lock.Close()
		return nil, err
	}
	for _, t := range b.topics {
		if t.state.Status == delivary.InFlight {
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
			if err := metadata.SyncDir(b.options.Directory); err != nil {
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
			return fmt.Errorf("invalid shared topic %s", n)
		}
		cursor, err := metadata.LoadCursor(p)
		if err != nil {
			return fmt.Errorf("load cursor for %s %w", name, err)
		}
		log, err := commitlog.Open(p, b.maxPayload, b.options.SegmentBytes, uint64(b.options.IndexStride))
		if err != nil {
			return err
		}
		if cursor < log.Start() || cursor > log.End() {
			return fmt.Errorf("cursor outside for the retained log for %s", name)
		}
		state, err := delivary.Open(p, log.Start(), log.End())
		if err != nil {
			return fmt.Errorf("recover delivery state for %s: %w", name, err)
		}
		dead, err := dlq.Open(p, name, b.maxPayload)
		if err != nil {
			return err
		}
		if err = dead.ValidateCursor(state.Cursor, state.Status == delivary.DeadPending); err != nil {
			return err
		}
		b.topics[name] = &storedTopic{
			dir:    p,
			log:    log,
			cursor: int64(cursor),
			state:  state,
			dead:   dead,
		}
	}
	return nil
}

func (b *Broker) MaxPayload() uint32 {
	return b.maxPayload
}

func (b *Broker) ready() error {
	if b.closed {
		return ErrClosed
	}
	if b.failed != nil {
		return fmt.Errorf("%w %v", ErrStorageUnavailable, b.failed)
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
	if err := protocol.ValidateTopic(name); err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	if _, ok := b.topics[name]; ok {
		return ErrTopicExsists
	}
	if len(b.topics) >= b.limits.MaxTopics {
		return ErrTopicLimit
	}
	if err := b.checkSpace(4096); err != nil {
		return nil
	}

	temp, err := os.MkdirTemp(b.options.Directory, ".pending")
	if err != nil {
		return b.fail(err)
	}
	if _, err = commitlog.Create(temp, b.maxPayload, b.options.SegmentBytes, uint64(b.options.IndexStride)); err != nil {
		return b.fail(err)
	}
	if err = delivary.Save(temp, delivary.Initial(0)); err != nil {
		return b.fail(err)
	}
	if _, err = dlq.Open(temp, name, b.maxPayload); err != nil {
		return b.fail(err)
	}
	path := b.path(name)
	if err := os.Rename(temp, path); err != nil {
		return b.fail(err)
	}

	if err = metadata.SyncDir(b.options.Directory); err != nil {
		return b.fail(err)
	}

	log, err := commitlog.Open(path, b.maxPayload, b.options.SegmentBytes, uint64(b.options.IndexStride))
	if err != nil {
		return b.fail(err)
	}

	dead, err := dlq.Open(path, name, b.maxPayload)
	if err != nil {
		return b.fail(err)
	}

	b.topics[name] = &storedTopic{
		dir:   path,
		log:   log,
		state: delivary.Initial(0),
		dead:  dead,
	}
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
		return ErrTopicNotEmpty
	}
	if t.cursor != int64(t.log.End()) {
		return ErrTopicNotEmpty
	}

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
	for _, t := range b.topics {
		if err := t.log.Retain(uint64(t.cursor), now, b.options.RetentionAge, b.options.RetentionBytes); err != nil {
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

func (b *Broker) RunMaintainance(ctx context.Context, report func(error)) {
	ticker := time.NewTicker(b.options.MaintenanceInterval)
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

	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return protocol.Receipt{}, err
	}
	t, ok := b.topics[r.Topic]
	if !ok {
		return protocol.Receipt{}, ErrTopicNotFOund
	}
	if err := b.retain(time.Now()); err != nil {
		return protocol.Receipt{}, err
	}
	if t.log.End()-uint64(t.cursor) >= uint64(b.limits.MaxMessagesPerTopic) {
		return protocol.Receipt{}, ErrQueueFull
	}
	if t.log.End() == math.MaxUint64 {
		return protocol.Receipt{}, fmt.Errorf("sequence exhausted")
	}

	receipt := protocol.Receipt{
		Sequence:    t.log.End(),
		TimestampNS: time.Now().UnixNano(),
	}
	if _, err := rand.Read(receipt.ID[:]); err != nil {
		return protocol.Receipt{}, err
	}

	m := &protocol.Message{
		Receipt: receipt,
		Data:    r.Data,
	}
	encoded, err := record.Encode(m, int32(b.maxPayload))
	if err != nil {
		return protocol.Receipt{}, err
	}

	n := int64(len(encoded))
	if n > b.limits.MaxBytesPerTopic-t.log.Bytes() {
		return protocol.Receipt{}, ErrQueueFull
	}
	remaining := b.limits.MaxTotalBytes

	for _, other := range b.topics {
		if other.log.Bytes() > remaining {
			return protocol.Receipt{}, ErrBrokerFull
		}
		remaining -= other.log.Bytes()
	}
	if n > remaining {
		return protocol.Receipt{}, ErrBrokerFull
	}

	if err := b.checkSpace(n + 4096); err != nil {
		return protocol.Receipt{}, err
	}
	if err := t.log.Append(m, encoded, b.options.SyncMode == "sync"); err != nil {
		return protocol.Receipt{}, b.fail(err)
	}

	return receipt, nil
}

func (b *Broker) Fetch(name string) (*protocol.Message, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}

	t, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFOund
	}
	if t.cursor == int64(t.log.End()) {
		return nil, nil
	}

	m, err := t.log.Read(uint64(t.cursor))
	if err != nil {
		return nil, b.fail(err)
	}
	if err := t.log.Sync(); err != nil {
		return nil, b.fail(err)
	}
	if err := metadata.SaveCursor(t.dir, uint64(t.cursor)+1); err != nil {
		return nil, b.fail(err)
	}
	t.cursor++
	return m, nil
}

func (b *Broker) ReadAt(name string, offset uint64) (*protocol.Message, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFOund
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
	if err := protocol.ValidateTopic(name); err != nil {
		return protocol.Offsets{}, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return protocol.Offsets{}, err
	}

	t, ok := b.topics[name]
	if !ok {
		return protocol.Offsets{}, ErrTopicNotFOund
	}

	return protocol.Offsets{
		Start:  t.log.Start(),
		End:    t.log.End(),
		Cursor: uint64(t.cursor),
	}, nil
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
		for _, t := range b.topics {
			result = errors.Join(result, t.log.Sync())
		}
	}

	return errors.Join(result, b.lock.Close())
}
