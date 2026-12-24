package client

import "github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"

func (c *Client) ReadAt(topic string, offset uint64) (*protocol.Message, error) {
	b, err := protocol.EncodeReadAt(topic, offset)
	if err != nil {
		return nil, err
	}

	r, err := c.request(protocol.OpReadAt, b)
	if err != nil {
		return nil, err
	}

	m, err := protocol.DecodeFetch(r.Payload)
	if err == nil && m == nil {
		return nil, protocol.ErrInvalidMessagingPayload
	}

	return m, err
}

func (c *Client) Offsets(topic string) (protocol.Offsets, error) {
	b, err := protocol.EncodeTopic(topic)
	if err != nil {
		return protocol.Offsets{}, nil
	}

	r, err := c.request(protocol.OpOffsets, b)
	if err != nil {
		return protocol.Offsets{}, err
	}

	return protocol.DecodeOffsets(r.Payload)
}
