package broker

import (
	"encoding/binary"
	"fmt"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/partition"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/commitlog"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func (b *Broker) allPartitions() []*storedTopic {
	var result []*storedTopic
	for _, root := range b.topics {
		result = append(result, root.parts...)
	}
	return result
}

func (b *Broker) resolve(name string, id int64) (*storedTopic, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}
	root, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFound
	}
	if id == -1 {
		if len(root.parts) != 1 {
			return nil, ErrPartitionRequired
		}
		id = 0
	}
	if id < 0 || id >= int64(len(root.parts)) {
		return nil, ErrInvalidPartition
	}
	return root.parts[id], nil
}

func (b *Broker) createPartition(name, dir string, id uint32) error {
	if _, err := commitlog.Create(dir, b.maxPayload, b.options.SegmentBytes, uint64(b.options.IndexStride)); err != nil {
		return err
	}
	if err := delivery.Save(dir, delivery.Initial(0)); err != nil {
		return err
	}
	_, err := dlq.Open(dir, partition.DLQScope(name, id), b.maxPayload)
	return err
}

func (b *Broker) openTopic(name, dir string, count uint32) (*storedTopic, error) {
	parts := make([]*storedTopic, 0, count)
	for i := uint32(0); i < count; i++ {
		path := partition.Dir(dir, i)
		log, err := commitlog.Open(path, b.maxPayload, b.options.SegmentBytes, uint64(b.options.IndexStride))
		if err != nil {
			return nil, fmt.Errorf("recover %s %d log: %w", name, i, err)
		}
		state, err := delivery.Open(path, log.Start(), log.End())
		if err != nil {
			return nil, fmt.Errorf("recover %s partition %d delivery: %w", name, i, err)
		}
		dead, err := dlq.Open(path, partition.DLQScope(name, i), b.maxPayload)
		if err != nil {
			return nil, fmt.Errorf("recover %s partition %d DLQ: %w", name, i, err)
		}
		if err := dead.ValidateCursor(state.Cursor, state.Status == delivery.DeadPending); err != nil {
			return nil, err
		}
		parts = append(parts, &storedTopic{
			dir:   path,
			log:   log,
			state: state,
			dead:  dead,
			name:  name,
			id:    i,
		})
	}
	root := parts[0]
	root.parts = parts
	return root, nil
}

func (b *Broker) DescribeTopic(name string) (uint32, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.ready(); err != nil {
		return 0, err
	}
	root, ok := b.topics[name]
	if !ok {
		return 0, ErrTopicNotFound
	}
	return uint32(len(root.parts)), nil
}

func (b *Broker) ReadBatch(r protocol.BatchRequest) ([]byte, error) {
	if r.Limit == 0 || r.Limit > uint16(protocol.MaxBatchCount) {
		return nil, protocol.ErrInvalidMessagingPayload
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.ready(); err != nil {
		return nil, err
	}
	t, err := b.resolve(r.Topic, int64(r.Partition))
	if err != nil {
		return nil, err
	}
	if r.Offset < t.log.Start() || r.Offset > t.log.End() {
		return nil, ErrOffsetOutOfRange
	}

	payload := make([]byte, 2)
	var count uint16
	for off := r.Offset; off < t.log.End() && count < r.Limit; off++ {
		m, err := t.log.Read(off)
		if err != nil {
			return nil, err
		}
		n := protocol.FetchOverhead + protocol.DataSize(m.Data)
		if len(payload)+4+n > int(b.maxPayload) {
			if count == 0 {
				return nil, ErrBatchTooSmall
			}
			break
		}
		raw := protocol.EncodeFetch(m)
		payload = binary.BigEndian.AppendUint32(payload, uint32(len(raw)))
		payload = append(payload, raw...)
		count++
	}
	binary.BigEndian.PutUint16(payload[:2], count)
	return payload, nil
}

func (b *Broker) CommitOffset(owner protocol.DeliveryToken, r protocol.CommitRequest) (protocol.Offsets, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.ready(); err != nil {
		return protocol.Offsets{}, err
	}
	t, err := b.resolve(r.Topic, int64(r.Partition))
	if err != nil {
		return protocol.Offsets{}, err
	}
	cursor := t.state.Cursor
	if r.Next != cursor {
		if r.Next < cursor || r.Next > t.log.End() || r.Next-cursor != 1 || r.Token == (protocol.DeliveryToken{}) {
			return protocol.Offsets{}, ErrInvalidCommit
		}
		ref := protocol.DeliveryRef{
			Topic:  r.Topic,
			Offset: cursor,
			Token:  r.Token,
		}
		if err := b.ackLocked(owner, t, ref); err != nil {
			return protocol.Offsets{}, err
		}
	}
	return protocol.Offsets{
		Start:  t.log.Start(),
		End:    t.log.End(),
		Cursor: t.state.Cursor,
	}, nil
}
