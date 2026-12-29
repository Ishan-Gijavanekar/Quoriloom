package commitlog

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/record"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/index"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var ErrOffsetOutOfRange = errors.New("offset out of range")

type segment struct {
	base, end uint64
	size      int64
	newest    int64
	path      string
	entries   index.Sparse
}

type Log struct {
	dir          string
	max          uint32
	segmentBytes int64
	stride       uint64
	segments     []*segment
	total        int64
}

func filename(base uint64) string {
	return fmt.Sprintf("%020d.log", base)
}

func (l *Log) Start() uint64 {
	return l.segments[0].base
}

func (l *Log) End() uint64 {
	return l.segments[len(l.segments)-1].end
}

func (l *Log) Bytes() int64 {
	return l.total
}

func Create(dir string, max uint32, segmentBytes int64, stride uint64) (*Log, error) {
	l := &Log{
		dir:          dir,
		max:          max,
		segmentBytes: segmentBytes,
		stride:       stride,
	}
	if err := l.createSegment(0); err != nil {
		return nil, err
	}
	return l, nil
}

func Open(dir string, max uint32, segmentBytes int64, stride uint64) (*Log, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	l := &Log{
		dir:          dir,
		max:          max,
		segmentBytes: segmentBytes,
		stride:       stride,
	}
	for _, e := range entries {
		if e.Name() == "cursor.meta" || e.Name() == "cursor.tmp" || e.Name() == "delivery.meta" || e.Name() == "delivary.meta" ||
			e.Name() == "delivery.meta.tmp" || (e.Name() == "dlq" && e.IsDir()) || e.Name() == "partitions.meta" || e.Name() == "partitions.meta.tmp" ||
			(e.Name() == "partitions" && e.IsDir()) {
			continue
		}
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			return nil, fmt.Errorf("unexpected topic file %s", e.Name())
		}
		base, err := strconv.ParseUint(strings.TrimSuffix(e.Name(), ".log"), 10, 64)
		if err != nil || filename(base) != e.Name() {
			return nil, fmt.Errorf("invalid segment filename %s", e.Name())
		}
		l.segments = append(l.segments, &segment{
			base: base,
			end:  base,
			path: filepath.Join(dir, e.Name()),
		})
	}

	if len(l.segments) == 0 {
		return nil, fmt.Errorf("topic has no segments")
	}
	sort.Slice(l.segments, func(i, j int) bool {
		return l.segments[i].base < l.segments[j].base
	})
	for i, s := range l.segments {
		if i > 0 && s.base != l.segments[i-1].end {
			return nil, fmt.Errorf("segment gap or overlap: %s", s.path)
		}
		active := i == len(l.segments)-1
		if err := l.scan(s, active); err != nil {
			return nil, fmt.Errorf("recover %s %w", s.path, err)
		}
		if !active && s.end == s.base {
			return nil, fmt.Errorf("empty sealed segment: %s", s.path)
		}
		l.total += s.size
	}
	return l, nil
}

func (l *Log) scan(s *segment, active bool) error {
	flags := os.O_RDONLY
	if active {
		flags = os.O_RDWR
	}
	f, err := os.OpenFile(s.path, flags, 0600)
	if err != nil {
		return err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	for pos := int64(0); pos < size; {
		m, n, err := record.DecodeAt(f, pos, size, l.max)
		if err == io.ErrUnexpectedEOF && active {
			if err = f.Truncate(pos); err != nil {
				return err
			}
			if err = f.Sync(); err != nil {
				return err
			}
			size = pos
			break
		}
		if err != nil {
			return err
		}
		if m.Receipt.Sequence != s.end || s.end == math.MaxUint64 {
			return fmt.Errorf("invalid record sequence")
		}
		l.note(s, m, pos, n)
		pos += n
	}
	s.size = size
	return nil
}

func (l *Log) note(s *segment, m *protocol.Message, pos, n int64) {
	if (s.end-s.base)%l.stride == 0 {
		s.entries = append(s.entries, index.Entry{
			Offset:   s.end,
			Position: pos,
		})
	}
	if s.end == s.base || m.Receipt.TimestampNS > s.newest {
		s.newest = m.Receipt.TimestampNS
	}
	s.end++
	s.size = pos + n
}

func (l *Log) createSegment(base uint64) error {
	path := filepath.Join(l.dir, filename(base))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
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

	if err := metadata.SyncDir(l.dir); err != nil {
		return err
	}
	l.segments = append(l.segments, &segment{
		base: base,
		end:  base,
		path: path,
	})
	return nil
}

func (l *Log) Sync() error {
	s := l.segments[len(l.segments)-1]
	f, err := os.OpenFile(s.path, os.O_RDWR, 0600)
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
	return nil
}

func (l *Log) Append(m *protocol.Message, encoded []byte, durable bool) error {
	if m == nil || m.Receipt.Sequence != l.End() || l.End() == math.MaxUint64 {
		return fmt.Errorf("invalid append sequence")
	}
	s := l.segments[len(l.segments)-1]
	n := int64(len(encoded))
	if s.size > 0 && n > l.segmentBytes-s.size {
		if err := l.Sync(); err != nil {
			return err
		}
		if err := l.createSegment(l.End()); err != nil {
			return err
		}
		s = l.segments[len(l.segments)-1]
	}
	f, err := os.OpenFile(s.path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	written, err := f.Write(encoded)
	if err == nil && written != len(encoded) {
		err = io.ErrShortWrite
	}
	if err == nil && durable {
		err = f.Sync()
	}

	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	l.note(s, m, s.size, n)
	l.total += n
	return nil
}

func (l *Log) Read(offset uint64) (*protocol.Message, error) {
	if offset < l.Start() || offset >= l.End() {
		return nil, ErrOffsetOutOfRange
	}
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].base > offset
	}) - 1
	s := l.segments[i]
	entry, ok := s.entries.Floor(offset)
	if !ok {
		return nil, fmt.Errorf("missing sparse index")
	}
	f, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	for pos, want := entry.Position, entry.Offset; pos < s.size; want++ {
		m, n, err := record.DecodeAt(f, pos, s.size, l.max)
		if err != nil {
			return nil, err
		}
		if m.Receipt.Sequence != want {
			return nil, fmt.Errorf("invalid read sequence")
		}
		if want == offset {
			return m, nil
		}
		pos += n
	}
	return nil, fmt.Errorf("offset missing from sequence")
}

func (l *Log) Retain(cursor uint64, now time.Time, age time.Duration, target int64) error {
	for len(l.segments) > 1 {
		s := l.segments[0]
		if s.end > cursor {
			break
		}
		expired := age > 0 && !time.Unix(0, s.newest).After(now.Add(-age))
		oversize := target > 0 && l.total > target
		if !expired && !oversize {
			break
		}
		if err := os.Remove(s.path); err != nil {
			return err
		}
		if err := metadata.SyncDir(l.dir); err != nil {
			return err
		}
		l.total -= s.size
		l.segments[0] = nil
		l.segments = l.segments[1:]
	}
	return nil
}
