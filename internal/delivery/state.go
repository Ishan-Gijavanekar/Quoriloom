package delivery

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

const (
	Pending       = "pending"
	InFlight      = "in_flight"
	RetryWait     = "retry_wait"
	DeadPending   = "dead_pending"
	maxStateBytes = 4096
)

type State struct {
	Version    int
	Cursor     uint64
	Status     string
	Attempt    uint32
	Token      protocol.DeliveryToken
	Owner      protocol.DeliveryToken
	DeadlineNS int64
	DueNS      int64
	FailedAtNS int64
	Reason     string
	LastAck    AckReceipt
}

type AckReceipt struct {
	Present bool
	Offset  uint64
	Token   protocol.DeliveryToken
	Owner   protocol.DeliveryToken
}

func Initial(cursor uint64) State {
	return State{
		Version: 1,
		Cursor:  cursor,
		Status:  Pending,
	}
}

func (s State) Advance(ack AckReceipt) State {
	next := Initial(s.Cursor + 1)
	next.LastAck = ack
	return next
}

func (s State) Validate(start, end uint64) error {
	zero := protocol.DeliveryToken{}
	bad := s.Version != 1 || s.Cursor < start || s.Cursor > end ||
		s.Attempt > 100 || !protocol.ValidFailureReason(s.Reason)
	if s.LastAck.Present {
		bad = bad || s.LastAck.Offset >= s.Cursor ||
			s.LastAck.Token == zero || s.LastAck.Owner == zero
	} else {
		bad = bad || s.LastAck != (AckReceipt{})
	}
	if s.Status != Pending && s.Cursor >= end {
		bad = true
	}

	switch s.Status {
	case Pending:
		bad = bad || s.Attempt != 0 || s.Token != zero || s.Owner != zero ||
			s.DeadlineNS != 0 || s.DueNS != 0 || s.FailedAtNS != 0 || s.Reason != ""
	case InFlight:
		bad = bad || s.Attempt == 0 || s.Token == zero || s.Owner == zero ||
			s.DeadlineNS <= 0 || s.DueNS != 0 || s.FailedAtNS != 0 || s.Reason != ""
	case RetryWait:
		bad = bad || s.Attempt == 0 || s.Token != zero || s.Owner != zero ||
			s.DeadlineNS != 0 || s.DueNS <= 0 || s.FailedAtNS <= 0 || s.Reason == ""
	case DeadPending:
		bad = bad || s.Attempt == 0 || s.Token != zero || s.Owner != zero ||
			s.DeadlineNS != 0 || s.DueNS != 0 || s.FailedAtNS <= 0 || s.Reason == ""
	default:
		bad = true
	}
	if bad {
		return fmt.Errorf("invalid delivery state")
	}
	return nil
}

func Save(dir string, s State) error {
	body, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if len(body) > maxStateBytes-8 {
		return fmt.Errorf("delivery state too large")
	}
	data := append([]byte("QLD1"), body...)
	data = binary.BigEndian.AppendUint32(data, crc32.ChecksumIEEE(data))
	return metadata.AtomicWrite(filepath.Join(dir, "delivery.meta"), data)
}

func load(dir string) (State, error) {
	f, err := os.Open(filepath.Join(dir, "delivery.meta"))
	if errors.Is(err, os.ErrNotExist) {
		f, err = os.Open(filepath.Join(dir, "delivary.meta"))
	}
	if err != nil {
		return State{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil {
		return State{}, err
	}
	if len(data) < 8 || len(data) > maxStateBytes || string(data[:4]) != "QLD1" || crc32.ChecksumIEEE(data[:len(data)-4]) !=
		binary.BigEndian.Uint32(data[len(data)-4:]) {
		return State{}, fmt.Errorf("corrupt delivery data")
	}

	var s State
	dec := json.NewDecoder(bytes.NewReader(data[4 : len(data)-4]))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return State{}, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return State{}, fmt.Errorf("invalid trailing delivery data: %v", err)
	}
	return s, nil
}

func Open(dir string, start, end uint64) (State, error) {
	s, err := load(dir)
	if errors.Is(err, os.ErrNotExist) {
		cursor, err := metadata.LoadCursor(dir)
		if err != nil {
			return State{}, fmt.Errorf("missing delivery state or legacy cursor: %w", err)
		}
		s = Initial(cursor)
		if err = s.Validate(start, end); err != nil {
			return State{}, err
		}
		if err = Save(dir, s); err != nil {
			return State{}, err
		}
	} else if err != nil {
		return State{}, err
	}

	if err := s.Validate(start, end); err != nil {
		return State{}, err
	}
	if _, err := os.Stat(filepath.Join(dir, "delivery.meta")); errors.Is(err, os.ErrNotExist) {
		if err := Save(dir, s); err != nil {
			return State{}, err
		}
		if err := os.Remove(filepath.Join(dir, "delivary.meta")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return State{}, err
		}
	} else if err != nil {
		return State{}, err
	}
	legacy := filepath.Join(dir, "cursor.meta")
	if err := os.Remove(legacy); err != nil && !errors.Is(err, os.ErrNotExist) {
		return State{}, err
	}
	return s, nil
}
