package dlq

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/record"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var ErrNotFound = errors.New("dead letter not found")

type Store struct {
	dir   string
	topic string
	max   uint32
	files map[uint64]int64
	bytes int64
}

func transferID(topic string, r protocol.Receipt) [32]byte {
	b := append([]byte(topic), 0)
	b = binary.BigEndian.AppendUint64(b, r.Sequence)
	b = append(b, r.ID[:]...)
	return sha256.Sum256(b)
}

func Build(topic string, m *protocol.Message, attempts uint32, at int64, reason string, max uint32) ([]byte, error) {
	if m == nil || attempts == 0 || at <= 0 || reason == "" || !protocol.ValidfailureReason(reason) {
		return nil, fmt.Errorf("invalid dead letter")
	}
	info := protocol.DeadLetterInfo{
		Offset:     m.Receipt.Sequence,
		MessageID:  m.Receipt.ID,
		Attempts:   attempts,
		FailedNS:   at,
		TransferID: transferID(topic, m.Receipt),
		Reason:     reason,
	}
	meta := protocol.EncodeDeadLetterInfo(&info)
	logRecord, err := record.Encode(m, int32(max))
	if err != nil {
		return nil, err
	}
	data := binary.BigEndian.AppendUint32([]byte("QLD!"), uint32(len(meta)))
	data = append(data, meta...)
	data = append(data, logRecord...)
	return binary.BigEndian.AppendUint32(data, crc32.ChecksumIEEE(data)), nil
}

func decode(topic string, data []byte, max uint32) (*protocol.DeadLetterInfo, *protocol.Message, error) {
	if len(data) < 12 || string(data[:4]) != "QLD!" || crc32.ChecksumIEEE(data[:len(data)-4]) != binary.BigEndian.Uint32(data[len(data)-4:]) {
		return nil, nil, fmt.Errorf("corrupt DLQ envelope")
	}
	n := int64(binary.BigEndian.Uint32(data[4:8]))
	if n < 71 || n > 71+protocol.MaxFailureReason || n > int64(len(data)-12) {
		return nil, nil, fmt.Errorf("invalid DLQ metadata length")
	}
	info, err := protocol.DecodeDeadLetterInfo(data[8 : 8+n])
	if err != nil || info == nil {
		return nil, nil, fmt.Errorf("invalid DLQ metadata")
	}
	raw := data[8+n : len(data)-4]
	m, used, err := record.DecodeAt(bytes.NewReader(raw), 0, int64(len(raw)), max)
	if err != nil || m == nil || used != int64(len(raw)) || m.Receipt.Sequence != info.Offset ||
		m.Receipt.ID != info.MessageID || transferID(topic, m.Receipt) != info.TransferID {
		return nil, nil, fmt.Errorf("invalid DLQ record")
	}

	return info, m, nil
}

func filename(offset uint64) string {
	return fmt.Sprintf("%020d.dlq", offset)
}

func Open(topicDir, topic string, max uint32) (*Store, error) {
	dir := filepath.Join(topicDir, "dlq")
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	if err := metadata.SyncDir(topicDir); err != nil {
		return nil, err
	}
	s := &Store{
		dir:   dir,
		topic: topic,
		max:   max,
		files: make(map[uint64]int64),
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".dlq.tmp") && !e.IsDir() {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return nil, err
			}
			continue
		}
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".dlq") {
			return nil, fmt.Errorf("unexpected DLQ file %s", e.Name())
		}
		offset, err := strconv.ParseUint(strings.TrimSuffix(e.Name(), ".dlq"), 10, 64)
		if err != nil || filename(offset) != e.Name() {
			return nil, fmt.Errorf("invalid DLQ filename")
		}
		raw, err := s.readRaw(offset)
		if err != nil {
			return nil, err
		}
		info, _, err := decode(topic, raw, max)
		if err != nil || info.Offset != offset {
			return nil, fmt.Errorf("invalid DLQ file %s", e.Name())
		}
		s.files[offset] = int64(len(raw))
		s.bytes += int64(len(raw))
	}

	if err := metadata.SyncDir(dir); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) readRaw(offset uint64) ([]byte, error) {
	f, err := os.Open(filepath.Join(s.dir, filename(offset)))
	if err != nil {
		return nil, err
	}
	defer f.Close()

	maxSize := int64(s.max) + record.HeaderSize + record.TrailerSize + 256
	raw, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err != nil {
		return nil, err
	}

	if int64(len(raw)) > maxSize {
		return nil, fmt.Errorf("oversized DLQ envelope")
	}

	return raw, nil
}

func (s *Store) Bytes() int64 {
	return s.bytes
}

func (s *Store) Has(offset uint64) bool {
	_, ok := s.files[offset]
	return ok
}

func (s *Store) Put(offset uint64, raw []byte) error {
	path := filepath.Join(s.dir, filename(offset))
	if s.Has(offset) {
		exsisting, err := s.readRaw(offset)
		if err != nil {
			return err
		}
		if !bytes.Equal(exsisting, raw) {
			return fmt.Errorf("conflicting DLQ transfer at offset %d", offset)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		err = f.Sync()
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		return metadata.SyncDir(s.dir)
	}
	if err := metadata.AtomicWrite(path, raw); err != nil {
		return err
	}
	s.files[offset] = int64(len(raw))
	s.bytes += int64(len(raw))
	return nil
}

func (s *Store) Read(offset uint64) (*protocol.DeadLetterInfo, *protocol.Message, error) {
	if !s.Has(offset) {
		return nil, nil, ErrNotFound
	}
	raw, err := s.readRaw(offset)
	if err != nil {
		return nil, nil, err
	}
	return decode(s.topic, raw, s.max)
}

func (s *Store) Next(start uint64) (*protocol.DeadLetterInfo, error) {
	var best uint64
	found := false
	for offset := range s.files {
		if offset >= start && (!found || offset < best) {
			best, found = offset, true
		}
	}
	if !found {
		return nil, nil
	}
	info, _, err := s.Read(best)
	return info, err
}

func (s *Store) ValidateCursor(cursor uint64, deadPending bool) error {
	for offset := range s.files {
		if offset > cursor || offset == cursor && !deadPending {
			return fmt.Errorf("DLQ record beyond committed progress")
		}
	}
	return nil
}
