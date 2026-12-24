//go:build linux

package metadata

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func Lock(root string) (*os.File, error) {
	if err := os.Mkdir(root, 0700); err != nil && !os.IsExist(err) {
		return nil, err
	}
	if err := SyncDir(filepath.Dir(root)); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(root, ".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock data directory: %w", err)
	}
	return f, nil
}

func HasFreeSpace(path string, reserve, needed int64) (bool, error) {
	var s syscall.Statfs_t
	if err := syscall.Statfs(path, &s); err != nil {
		return false, err
	}
	block := uint64(s.Bsize)
	if block == 0 {
		return false, fmt.Errorf("invalid filesystem block size")
	}
	want := uint64(reserve) + uint64(needed)
	blocks := want / block
	if want%block != 0 {
		blocks++
	}

	return uint64(s.Bavail) >= blocks, nil
}
