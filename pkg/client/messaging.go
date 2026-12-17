package client

import "github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"

func (c *Client) CreateTopic(name string) error {
	return c.topicCommand(protocol.OpCreateTopic, name)
}

func (c *Client) DeleteTopic(name string) error {
	return c.topicCommand(protocol.OpDeleteTopic, name)
}

func (c *Client) topicCommand(op protocol.Opcode, name string) error {
	b, err := protocol.EncodeTopic(name)
	if err != nil {
		return err
	}
	r, err := c.request(op, b)
	if err != nil {
		return err
	}
	if len(r.Payload) != 0 {
		return protocol.ErrInvalidMessagingPayload
	}

	return nil
}

func (c *Client) ListTopic(after string, limit uint16) (protocol.TopicPage, error) {
	b, err := protocol.EncodeListRequest(protocol.ListRequest{
		After: after,
		Limit: limit,
	})
	if err != nil {
		return protocol.TopicPage{}, err
	}
	r, err := c.request(protocol.OpListTopics, b)
	if err != nil {
		return protocol.TopicPage{}, err
	}
	return protocol.DecodeTopicPage(r.Payload)
}

func (c *Client) Publish(name string, data protocol.MessageData) (protocol.Receipt, error) {
	b, err := protocol.EncodePublish(protocol.PublishRequest{
		Topic: name,
		Data:  data,
	})
	if err != nil {
		return protocol.Receipt{}, err
	}
	r, err := c.request(protocol.OpPublish, b)
	if err != nil {
		return protocol.Receipt{}, err
	}

	return protocol.DecodeReceipt(r.Payload)
}

func (c *Client) Fetch(name string) (*protocol.Message, error) {
	b, err := protocol.EncodeTopic(name)
	if err != nil {
		return nil, err
	}
	r, err := c.request(protocol.OpFetch, b)
	if err != nil {
		return nil, err
	}

	return protocol.DecodeFetch(r.Payload)
}
