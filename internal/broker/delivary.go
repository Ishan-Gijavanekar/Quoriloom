package broker

import (
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/delivary"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var (
	ErrStaledelivary  = errors.New("stale or invalid delivery")
	ErrdelivaryCredit = errors.New("consumer delivery credit exhausted")
	ErrDLQFull        = errors.New("dead letter capacity reached")
	ErrManualAck      = errors.New("manual acknowledgement required; use CLAIM")
)

func (b *Broker) save(t *storedTopic, s delivary.State) error {
	if err := s.Validate(t.log.Start(), t.log.End()); err != nil {
		return b.fail(err)
	}
	if err := delivary.Save(t.dir, s); err != nil {
		return b.fail(err)
	}
	t.state = s
	t.cursor = int64(s.Cursor)
	return nil
}

func (b *Broker) markFailure(t *storedTopic, now time.Time, reason string) error {
	s := t.state
	s.Token = protocol.DelivaryToken{}
	s.Owner = protocol.DelivaryToken{}
	s.DeadlineNS = 0
	s.FailedAtNS = now.UnixNano()
	s.Reason = reason
	if s.Attempt >= b.delivaryOptions.Retry.MaxAttempts {
		s.Status = delivary.DeadPending
		s.DueNS = 0
	} else {
		s.Status = delivary.RetryWait
		s.DueNS = now.Add(b.delivaryOptions.Retry.Delay(s.Attempt)).UnixNano()
	}
	return b.save(t, s)
}

func (b *Broker) finishDead(name string, t *storedTopic) error {
	s := t.state
	m, err := t.log.Read(s.Cursor)
	if err != nil {
		return b.fail(err)
	}
	raw, err := dlq.Build(name, m, s.Attempt, s.FailedAtNS, s.Reason, b.maxPayload)
	if err != nil {
		return b.fail(err)
	}
	n := int64(len(raw))

	if !t.dead.Has(s.Cursor) {
		if n > b.delivaryOptions.MaxDLQBytes-t.dead.Bytes() {
			return ErrDLQFull
		}
		remaining := b.delivaryOptions.MaxDLQTotalBytes
		for _, other := range b.topics {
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
	if t.state.Status == delivary.InFlight && now.UnixNano() >= t.state.DeadlineNS {
		if err := b.markFailure(t, now, "visibility timeout"); err != nil {
			return err
		}
	}

	if t.state.Status == delivary.RetryWait &&
		t.state.Attempt >= b.delivaryOptions.Retry.MaxAttempts {
		s := t.state
		s.Status = delivary.DeadPending
		s.DueNS = 0
		if err := b.save(t, s); err != nil {
			return err
		}
	}
	if t.state.Status == delivary.DeadPending {
		return b.finishDead(name, t)
	}
	return nil
}

func (b *Broker) maintainDeliveries(now time.Time) error {
	for name, t := range b.topics {
		err := b.tickTopic(name, t, now)
		if errors.Is(err, ErrDLQFull) || errors.Is(err, ErrLowDisk) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (b *Broker) Claim(owner protocol.DelivaryToken, name string) (*protocol.Lease, error) {
	if err := protocol.ValidateTopic(name); err != nil {
		return nil, err
	}
	if owner == (protocol.DelivaryToken{}) {
		return nil, ErrStaledelivary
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
	now := time.Now()
	if err := b.tickTopic(name, t, now); err != nil {
		return nil, err
	}
	s := t.state
	if s.Cursor == t.log.End() || s.Status == delivary.InFlight ||
		(s.Status == delivary.RetryWait && now.UnixNano() < s.DueNS) {
		return nil, nil
	}

	total, own := 0, 0
	for _, other := range b.topics {
		if other.state.Status == delivary.InFlight {
			total++
			if other.state.Owner == owner {
				own++
			}
		}
	}
	if total >= b.delivaryOptions.MaxInFlight || own >= b.delivaryOptions.MaxPerConnection {
		return nil, ErrdelivaryCredit
	}

	if err := t.log.Sync(); err != nil {
		return nil, b.fail(err)
	}
	var token protocol.DelivaryToken
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	if token == (protocol.DelivaryToken{}) {
		return nil, fmt.Errorf("invalid generated delivery token")
	}

	s.Status = delivary.InFlight
	s.Attempt++
	s.Token = token
	s.Owner = owner
	s.DeadlineNS = time.Now().Add(b.delivaryOptions.Visibility).UnixNano()
	s.DueNS = 0
	s.FailedAtNS = 0
	s.Reason = ""
	if err := b.save(t, s); err != nil {
		return nil, err
	}
	return &protocol.Lease{
		Offset: s.Cursor, Token: s.Token, Attempt: s.Attempt, DeadlineNS: s.DeadlineNS,
	}, nil
}

func (b *Broker) active(owner protocol.DelivaryToken, r protocol.DelivaryRef, now time.Time) (*storedTopic, error) {
	t, ok := b.topics[r.Topic]
	if !ok {
		return nil, ErrTopicNotFOund
	}
	s := t.state
	if s.Status != delivary.InFlight || s.Cursor != r.Offset || s.Token != r.Token || s.Owner != owner {
		return nil, ErrStaledelivary
	}
	if now.UnixNano() >= s.DeadlineNS {
		if err := b.markFailure(t, now, "visibility timeout"); err != nil {
			return nil, err
		}
		return nil, ErrStaledelivary
	}
	return t, nil
}

func (b *Broker) Readdelivary(owner protocol.DelivaryToken, r protocol.DelivaryRef) (*protocol.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, err := b.active(owner, r, time.Now())
	if err != nil {
		return nil, err
	}
	m, err := t.log.Read(r.Offset)
	if err != nil {
		return nil, b.fail(err)
	}
	return m, nil
}

func (b *Broker) Ack(owner protocol.DelivaryToken, r protocol.DelivaryRef) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	t, ok := b.topics[r.Topic]
	if !ok {
		return ErrTopicNotFOund
	}
	last := t.state.LastAck
	if last.Present && last.Offset == r.Offset && last.Token == r.Token && last.Owner == owner {
		return nil
	}
	t, err := b.active(owner, r, time.Now())
	if err != nil {
		return err
	}
	receipt := delivary.AckReceipt{Present: true, Offset: r.Offset, Token: r.Token, Owner: owner}
	return b.save(t, t.state.Advance(receipt))
}

func (b *Broker) Nack(owner protocol.DelivaryToken, r protocol.DelivaryRef, reason string) error {
	if !protocol.ValidfailureReason(reason) {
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
	t, err := b.active(owner, r, time.Now())
	if err != nil {
		return err
	}

	return b.markFailure(t, time.Now(), reason)
}

func (b *Broker) ReleaseOwner(owner protocol.DelivaryToken) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return err
	}
	for _, t := range b.topics {
		if t.state.Status == delivary.InFlight && t.state.Owner == owner {
			if err := b.markFailure(t, time.Now(), "consumer disconnected"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Broker) DLQNext(name string, start uint64) (*protocol.DeadLetterInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFOund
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
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ready(); err != nil {
		return nil, err
	}
	t, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFOund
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
