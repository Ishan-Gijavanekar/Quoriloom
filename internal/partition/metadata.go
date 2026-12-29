package partition

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/storage/metadata"
)

const (
	MaxCount = 256
	MaxTotal = 10000
)

type Options struct {
	MaxPerTopic uint32
	MaxTotal    uint32
}

func DefaultOptions() Options {
	return Options{
		MaxPerTopic: 16,
		MaxTotal:    1024,
	}
}

func (o Options) Validate() error {
	if o.MaxPerTopic == 0 || o.MaxPerTopic > MaxCount || o.MaxTotal < o.MaxPerTopic || o.MaxTotal > MaxTotal {
		return fmt.Errorf("invalid partition limits")
	}
	return nil
}

// Key maps a message key to a partition using 32-bit FNV-1a.
func Key(key []byte, count uint32) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(key)
	return h.Sum32() % count
}

// Partition zero uses the topic root; other partitions use subdirectories.
func Dir(root string, id uint32) string {
	if id == 0 {
		return root
	}
	return filepath.Join(root, "partitions", fmt.Sprintf("p-%08d", id))
}

// DLQScope preserves the transfer identity for partition zero
func DLQScope(topic string, id uint32) string {
	if id == 0 {
		return topic
	}
	return topic + "/" + strconv.FormatUint(uint64(id), 10)
}

func Save(root string, count uint32) error {
	if count == 0 || count > MaxCount {
		return fmt.Errorf("invalid partition count")
	}
	b := binary.BigEndian.AppendUint32([]byte("QLP1"), count)
	b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	return metadata.AtomicWrite(filepath.Join(root, "partitions.meta"), b)
}

// Load accepts a missing manifest for a legacy flat layout. The broker
// validates partition zero before writing the manifest.
func Load(root string) (count uint32, legacy bool, err error) {
	path := filepath.Join(root, "partitions.meta")
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(filepath.Join(root, "partitions")); !errors.Is(err, os.ErrNotExist) {
			return 0, false, fmt.Errorf("missing partition manifest with partition directory")
		}
		return 1, true, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, false, err
	}
	var b [12]byte
	if info.Size() != int64(len(b)) {
		return 0, false, fmt.Errorf("invalid partition manifest size")
	}
	if _, err = f.ReadAt(b[:], 0); err != nil {
		return 0, false, err
	}
	count = binary.BigEndian.Uint32(b[4:8])
	if string(b[:4]) != "QLP1" || count == 0 || count > MaxCount ||
		binary.BigEndian.Uint32(b[8:12]) != crc32.ChecksumIEEE(b[:8]) {
		return 0, false, fmt.Errorf("corrupt partition manifest")
	}
	return count, false, nil
}

// ValidateLayout rejects missing, extra, or misnamed partitions.
func ValidateLayout(root string, count uint32) error {
	dir := filepath.Join(root, "partitions")
	entries, err := os.ReadDir(dir)
	if count == 1 && errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if count == 1 || len(entries) != int(count-1) {
		return fmt.Errorf("partition directory count mismatch")
	}
	for id := uint32(1); id < count; id++ {
		e := entries[id-1]
		if !e.IsDir() || e.Name() != filepath.Base(Dir(root, id)) {
			return fmt.Errorf("invalid partition directory %s", e.Name())
		}
	}
	return nil
}
