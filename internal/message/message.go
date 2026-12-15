package message

import (
	"bytes"
	"strings"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

type Record struct {
	Receipt protocol.Receipt
	Data    protocol.MessageData
	Cost    int64
}

func CopyData(d protocol.MessageData) protocol.MessageData {
	out := protocol.MessageData{
		Key:     bytes.Clone(d.Key),
		Body:    bytes.Clone(d.Body),
		Headers: make([]protocol.Header, len(d.Headers)),
	}
	for i, h := range d.Headers {
		out.Headers[i] = protocol.Header{
			Name:  strings.Clone(h.Name),
			Value: bytes.Clone(h.Value),
		}
	}
	return out
}

func Cost(d protocol.MessageData) int64 {
	return int64(protocol.DataSize(d)) + 256 + 64*int64(len(d.Headers))
}
