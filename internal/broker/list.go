package broker

import (
	"sort"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func (b *Broker) ListTopics(r protocol.ListRequest) (protocol.TopicPage, error) {
	if _, err := protocol.EncodeListRequest(r); err != nil {
		return protocol.TopicPage{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		if name > r.After {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	page := protocol.TopicPage{}
	size := 3
	for _, name := range names {
		if len(page.Names) >= int(r.Limit) || size+2+len(name) > int(b.maxPayload) {
			page.More = true
			break
		}
		page.Names = append(page.Names, name)
		size += 2 + len(name)
	}

	return page, nil
}
