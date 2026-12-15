package queue

import (
	"container/list"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/message"
)

type Queue struct {
	items list.List
	bytes int64
}

func (q *Queue) Len() int {
	return q.items.Len()
}

func (q *Queue) Bytes() int64 {
	return q.bytes
}

func (q *Queue) Push(r message.Record) {
	q.items.PushBack(r)
	q.bytes += r.Cost
}

func (q *Queue) Pop() (message.Record, bool) {
	e := q.items.Front()
	if e == nil {
		return message.Record{}, false
	}
	r := q.items.Remove(e).(message.Record)
	q.bytes -= r.Cost
	return r, true
}
