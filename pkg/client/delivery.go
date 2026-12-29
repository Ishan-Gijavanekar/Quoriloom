package client

import "github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"

type Delivery struct {
	Ref     protocol.DeliveryRef
	Lease   protocol.Lease
	Message *protocol.Message
}

func (c *Client) Recceive(topic string) (*Delivery, error) {
	b, err := protocol.EncodeTopic(topic)
	if err != nil {
		return nil, err
	}
	r, err := c.request(protocol.OpClaim, b)
	if err != nil {
		return nil, err
	}
	lease, err := protocol.DecodeLease(r.Payload)
	if err != nil || lease == nil {
		return nil, err
	}
	ref := protocol.DeliveryRef{
		Topic:  topic,
		Offset: lease.Offset,
		Token:  lease.Token,
	}
	b, err = protocol.EncodeDeliveryRef(ref)
	if err != nil {
		return nil, err
	}
	r, err = c.request(protocol.OpReadDelivery, b)
	if err != nil {
		return nil, err
	}
	m, err := protocol.DecodeFetch(r.Payload)
	if err != nil {
		return nil, err
	}
	if m == nil || m.Receipt.Sequence != lease.Offset {
		return nil, protocol.ErrInvalidMessagingPayload
	}
	return &Delivery{
		Ref:     ref,
		Lease:   *lease,
		Message: m,
	}, nil
}

func (c *Client) Ack(ref protocol.DeliveryRef) error {
	b, err := protocol.EncodeDeliveryRef(ref)
	if err != nil {
		return err
	}
	r, err := c.request(protocol.OpAck, b)
	if err != nil {
		return err
	}
	if len(r.Payload) != 0 {
		return protocol.ErrInvalidMessagingPayload
	}
	return nil
}

func (c *Client) Nack(ref protocol.DeliveryRef, reason string) error {
	b, err := protocol.EncodeNack(ref, reason)
	if err != nil {
		return err
	}
	r, err := c.request(protocol.OpNack, b)
	if err != nil {
		return err
	}
	if len(r.Payload) != 0 {
		return protocol.ErrInvalidMessagingPayload
	}
	return nil
}

func (c *Client) DLQNext(topic string, start uint64) (*protocol.DeadLetterInfo, error) {
	b, err := protocol.EncodeReadAt(topic, start)
	if err != nil {
		return nil, err
	}
	r, err := c.request(protocol.OpDLQNext, b)
	if err != nil {
		return nil, err
	}
	return protocol.DecodeDeadLetterInfo(r.Payload)
}

func (c *Client) DLQRead(topic string, offset uint64) (*protocol.Message, error) {
	b, err := protocol.EncodeReadAt(topic, offset)
	if err != nil {
		return nil, err
	}
	r, err := c.request(protocol.OpDLQRead, b)
	if err != nil {
		return nil, err
	}
	m, err := protocol.DecodeFetch(r.Payload)
	if err == nil && (m == nil || m.Receipt.Sequence != offset) {
		return nil, protocol.ErrInvalidMessagingPayload
	}
	return m, err
}
