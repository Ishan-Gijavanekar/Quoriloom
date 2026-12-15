package topic

import "github.com/Ishan-Gijavanekar/Quoriloom/internal/queue"

type Topic struct {
	Queue        queue.Queue
	NextSequence uint64
}
