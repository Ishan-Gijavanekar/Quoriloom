//go:build !linux

package metadata

import (
	"fmt"
	"os"
)

func Lock(root string) (*os.File, error) {
	return nil, fmt.Errorf("phase 4 persistent storage requires Linux")
}

func HasFreeSpace(path string, reserve, needed int64) (bool, error) {
	return false, fmt.Errorf("filesystem quota check requires linux")
}
