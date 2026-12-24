package storage

import (
	"fmt"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/record"
)

type Options struct {
	Directory           string
	SyncMode            string
	SegmentBytes        int64
	IndexStride         int64
	RetentionAge        time.Duration
	RetentionBytes      int64
	MinFreeBytes        int64
	MaintenanceInterval time.Duration
}

func (o Options) Validate(max uint32) error {
	if o.Directory == "" || (o.SyncMode != "sync" && o.SyncMode != "async") ||
		o.SegmentBytes < int64(max)+record.HeaderSize+record.TrailerSize ||
		o.IndexStride == 0 || o.IndexStride > 65536 || o.RetentionAge < 0 ||
		o.RetentionBytes < 0 || o.MinFreeBytes < 0 || o.MaintenanceInterval <= 0 {
		return fmt.Errorf("invalid storage configuration")
	}
	return nil
}
