package metadata

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

func SyncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func SaveCursor(dir string, cursor uint64) error {
	var b [20]byte
	copy(b[:4], "QLCR")

	binary.BigEndian.PutUint32(b[4:8], 1)
	binary.BigEndian.PutUint64(b[8:16], cursor)
	binary.BigEndian.PutUint32(b[16:20], crc32.ChecksumIEEE(b[:16]))

	tmp := filepath.Join(dir, "cursor.tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	n, err := f.Write(b[:])
	if err == nil && n != len(b) {
		err = fmt.Errorf("short cursor write")
	}
	if err == nil {
		err = f.Sync()
	}

	closeErr := f.Close()

	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}

	if err = os.Rename(tmp, filepath.Join(dir, "cursor.meta")); err != nil {
		return err
	}

	return SyncDir(dir)
}

func LoadCursor(dir string) (uint64, error) {
	path := filepath.Join(dir, "cursor.meta")
	f, err := os.Open(path)

	if err != nil {
		return 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() != 20 {
		return 0, fmt.Errorf("inavlid cursor size")
	}

	var b [20]byte
	if _, err := f.ReadAt(b[:], 0); err != nil {
		return 0, err
	}
	if string(b[:4]) != "QLCR" || binary.BigEndian.Uint32(b[4:8]) != 1 || crc32.ChecksumIEEE(b[:16]) !=
		binary.BigEndian.Uint32(b[16:]) {
		return 0, fmt.Errorf("corrupt cursor metadata")
	}

	return binary.BigEndian.Uint64(b[8:16]), nil
}
