package broker

import (
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivery"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/partition"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var (
	ErrStaleDelivery  = errors.New("stale or invalid delivery")
	ErrDeliveryCredit = errors.New("consumer delivery credit exhausted")
	ErrDLQFull        = errors.New("dead letter capacity reached")
	ErrManualAck      = errors.New("manual acknowledgement required; use CLAIM")
)

func (b *Broker) save(t *storedTopic, s delivery.State) error {
	if err := s.Validate(t.log.Start(), t.log.End()); err != nil {
		return b.fail(err)
	}
	if err := delivery.Save(t.dir, s); err != nil {
		return b.fail(err)
	}
	t.state = s
	return nil
}

func (b *Broker) markFailure(t *storedTopic, now time.Time, reason string) error {
	s := t.state
	s.Token = protocol.DeliveryToken{}
	s.Owner = protocol.DeliveryToken{}
	s.DeadlineNS = 0
	s.FailedAtNS = now.UnixNano()
	s.Reason = reason
	if s.Attempt >= b.deliveryOptions.Retry.MaxAttempts {
		s.Status = delivery.DeadPending
		s.DueNS = 0
	} else {
		s.Status = delivery.RetryWait
		s.DueNS = now.Add(b.deliveryOptions.Retry.Delay(s.Attempt)).UnixNano()
	}
	return b.save(t, s)
}

func (b *Broker) finishDead(name string, t *storedTopic) error {
	s := t.state
	m, err := t.log.Read(s.Cursor)
	if err != nil {
		return b.fail(err)
	}
	raw, err := dlq.Build(partition.DLQScope(name, t.id), m, s.Attempt, s.FailedAtNS, s.Reason, b.maxPayload)
	if err != nil {
		return b.fail(err)
	}
	n := int64(len(raw))

	if !t.dead.Has(s.Cursor) {
		if n > b.deliveryOptions.MaxDLQBytes-t.dead.Bytes() {
			return ErrDLQFull
		}
		remaining := b.deliveryOptions.MaxDLQTotalBytes
		for _, other := range b.allPartitions() {
			if other.dead.Bytes() > remaining {
				return ErrDLQFull
			}
			remaining -= other.dead.Bytes()
		}
		if n > remaining {
			return ErrDLQFull
		}
		if err := b.checkSpace(n + 8192); err != nil {
			return err
		}
	}

	if err := t.dead.Put(s.Cursor, raw); err != nil {
		return b.fail(err)
	}
	return b.save(t, s.Advance(s.LastAck))
}

func (b *Broker) tickTopic(name string, t *storedTopic, now time.Time) error {
	if t.state.Status == delivery.InFlight && now.UnixNano() >= t.state.DeadlineNS {
		if err := b.markFailure(t, now, "visibility timeout"); err != nil {
			return err
		}
	}

	if t.state.Status == delivery.RetryWait &&
		t.state.Attempt >= b.deliveryOptions.Retry.MaxAttempts {
		s := t.state
		s.Status = delivery.DeadPending
		s.DueNS = 0
		if err := b.save(t, s); err != nil {
			return err
		}
	}
	if t.state.Status == delivery.DeadPending {
		return b.finishDead(name, t)
	}
	return nil
}

func (b *Broker) maintainDeliveries(now time.Time) error {
	for _, t := range b.allPartitions() {
		err := b.tickTopic(t.name, t, now)
		if errors.Is(err, ErrDLQFull) || errors.Is(err, ErrLowDisk) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (b *Broker) Claim(owner protocol.DeliveryToken, name string) (*protocol.Lease, error) {
	return b.claim(owner, name, -1)
}

func (b *Broker) ClaimPartition(owner protocol.DeliveryToken, name string, id uint32) (*protocol.Lease, error) {
	return b.claim(owner, name, int64(id))
}

func (b *Broker) claim(owner protocol.DeliveryToken, name string, id int64) (*protocol.Lease, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}
	if owner == (protocol.DeliveryToken{}) {
		return nil, ErrStaleDelivery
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
	now := time.Now()
	if err := b.tickTopic(name, t, now); err != nil {
		return nil, err
	}
	s := t.state
	if s.Cursor == t.log.End() || s.Status == delivery.InFlight || (s.Status == delivery.RetryWait && now.UnixNano() < s.DueNS) {
		return nil, nil
	}

	total, own := 0, 0
	for _, other := range b.allPartitions() {
		if other.state.Status == delivery.InFlight {
			total++
			if other.state.Owner == owner {
				own++
			}
		}
	}
	if total >= b.deliveryOptions.MaxInFlight || own >= b.deliveryOptions.MaxPerConnection {
		return nil, ErrDeliveryCredit
	}

	if err := t.log.Sync(); err != nil {
		return nil, b.fail(err)
	}
	var token protocol.DeliveryToken
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	if token == (protocol.DeliveryToken{}) {
		return nil, fmt.Errorf("invalid generated delivery token")
	}

	s.Status = delivery.InFlight
	s.Attempt++
	s.Token = token
	s.Owner = owner
	s.DeadlineNS = time.Now().Add(b.deliveryOptions.Visibility).UnixNano()
	s.DueNS = 0
	s.FailedAtNS = 0
	s.Reason = ""
	if err := b.save(t, s); err != nil {
		return nil, err
	}
	return &protocol.Lease{
		Offset:     s.Cursor,
		Token:      s.Token,
		Attempt:    s.Attempt,
		DeadlineNS: s.DeadlineNS,
	}, nil
}

func (b *Broker) active(owner protocol.DeliveryToken, t *storedTopic, r protocol.DeliveryRef, now time.Time) (*storedTopic, error) {
	s := t.state
	if s.Status != delivery.InFlight || s.Cursor != r.Offset || s.Token != r.Token || s.Owner != owner {
		return nil, ErrStaleDelivery
	}
	if now.UnixNano() >= s.DeadlineNS {
		if err := b.markFailure(t, now, "visibility timeout"); err != nil {
			return nil, err
		}
		return nil, ErrStaleDelivery
	}
	return t, nil
}

func (b *Broker) readDelivery(owner protocol.DeliveryToken, id int64, r protocol.DeliveryRef) (*protocol.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, err := b.resolve(r.Topic, id)
	if err != nil {
		return nil, err
	}
	t, err = b.active(owner, t, r, time.Now())
	if err != nil {
		return nil, err
	}
	m, err := t.log.Read(r.Offset)
	if err != nil {
		return nil, b.fail(err)
	}
	return m, nil
}

func (b *Broker) ReadDelivery(owner protocol.DeliveryToken, r protocol.DeliveryRef) (*protocol.Message, error) {
	return b.readDelivery(owner, -1, r)
}

func (b *Broker) ReadPartitionDelivery(owner protocol.DeliveryToken, r protocol.PartitionRef) (*protocol.Message, error) {
	return b.readDelivery(owner, int64(r.Partition), r.Ref)
}

func (b *Broker) ack(owner protocol.DeliveryToken, id int64, r protocol.DeliveryRef) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	t, err := b.resolve(r.Topic, id)
	if err != nil {
		return err
	}
	return b.ackLocked(owner, t, r)
}

func (b *Broker) Ack(owner protocol.DeliveryToken, r protocol.DeliveryRef) error {
	return b.ack(owner, -1, r)
}

func (b *Broker) AckPartition(owner protocol.DeliveryToken, r protocol.PartitionRef) error {
	return b.ack(owner, int64(r.Partition), r.Ref)
}

func (b *Broker) ackLocked(owner protocol.DeliveryToken, t *storedTopic, r protocol.DeliveryRef) error {
	last := t.state.LastAck
	if last.Present && last.Offset == r.Offset && last.Token == r.Token && last.Owner == owner {
		return nil
	}
	t, err := b.active(owner, t, r, time.Now())
	if err != nil {
		return err
	}
	receipt := delivery.AckReceipt{
		Present: true,
		Offset:  r.Offset,
		Token:   r.Token,
		Owner:   owner,
	}
	return b.save(t, t.state.Advance(receipt))
}

func (b *Broker) Nack(owner protocol.DeliveryToken, r protocol.DeliveryRef, reason string) error {
	return b.nack(owner, -1, r, reason)
}

func (b *Broker) NackPartition(owner protocol.DeliveryToken, r protocol.PartitionRef, reason string) error {
	return b.nack(owner, int64(r.Partition), r.Ref, reason)
}

func (b *Broker) nack(owner protocol.DeliveryToken, id int64, r protocol.DeliveryRef, reason string) error {
	if !protocol.ValidFailureReason(reason) {
		return protocol.ErrInvalidMessagingPayload
	}
	if reason == "" {
		reason = "consumer rejected"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	t, err := b.resolve(r.Topic, id)
	if err != nil {
		return err
	}
	t, err = b.active(owner, t, r, time.Now())
	if err != nil {
		return err
	}

	return b.markFailure(t, time.Now(), reason)
}

func (b *Broker) ReleaseOwner(owner protocol.DeliveryToken) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	for _, t := range b.allPartitions() {
		if t.state.Status == delivery.InFlight && t.state.Owner == owner {
			if err := b.markFailure(t, time.Now(), "consumer disconnected"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Broker) DLQNext(name string, start uint64) (*protocol.DeadLetterInfo, error) {
	return b.dlqNext(name, -1, start)
}

func (b *Broker) PartitionDLQNext(name string, id uint32, start uint64) (*protocol.DeadLetterInfo, error) {
	return b.dlqNext(name, int64(id), start)
}

func (b *Broker) dlqNext(name string, id int64, start uint64) (*protocol.DeadLetterInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, err := b.resolve(name, id)
	if err != nil {
		return nil, err
	}
	info, err := t.dead.Next(start)
	if err != nil {
		return nil, b.fail(err)
	}
	if info != nil && info.Offset >= t.state.Cursor {
		return nil, nil
	}
	return info, nil
}

func (b *Broker) DLQRead(name string, offset uint64) (*protocol.Message, error) {
	return b.dlqRead(name, -1, offset)
}

func (b *Broker) PartitionDLQRead(name string, id uint32, offset uint64) (*protocol.Message, error) {
	return b.dlqRead(name, int64(id), offset)
}

func (b *Broker) dlqRead(name string, id int64, offset uint64) (*protocol.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, err := b.resolve(name, id)
	if err != nil {
		return nil, err
	}
	if offset >= t.state.Cursor {
		return nil, dlq.ErrNotFound
	}
	_, m, err := t.dead.Read(offset)
	if errors.Is(err, dlq.ErrNotFound) {
		return nil, err
	}
	if err != nil {
		return nil, b.fail(err)
	}
	return m, nil
}
