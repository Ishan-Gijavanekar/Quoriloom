package client

import (
	"encoding/binary"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

type PartitionDelivery struct {
	Ref     protocol.PartitionRef
	Lease   protocol.Lease
	Message *protocol.Message
}

func (c *Client) partitionRequest(op protocol.Opcode, id uint32, payload []byte) (*protocol.Frame, error) {
	return c.request(op, protocol.PrefixPartition(id, payload))
}

func (c *Client) partitionCommand(op protocol.Opcode, id uint32, payload []byte) error {
	response, err := c.partitionRequest(op, id, payload)
	if err != nil {
		return err
	}
	if len(response.Payload) != 0 {
		return protocol.ErrInvalidMessagingPayload
	}
	return nil
}

func (c *Client) CreatePartitionedTopic(name string, count uint32) error {
	b, err := protocol.EncodeTopic(name)
	if err != nil {
		return err
	}
	return c.partitionCommand(protocol.OpCreatePartitioned, count, b)
}

func (c *Client) DescribeTopic(name string) (uint32, error) {
	b, err := protocol.EncodeTopic(name)
	if err != nil {
		return 0, err
	}
	response, err := c.request(protocol.OpDescribeTopic, b)
	if err != nil {
		return 0, err
	}
	if len(response.Payload) != 4 {
		return 0, protocol.ErrInvalidMessagingPayload
	}
	count := binary.BigEndian.Uint32(response.Payload)
	if count == 0 {
		return 0, protocol.ErrInvalidMessagingPayload
	}
	return count, nil
}

func (c *Client) PublishRouted(name string, data protocol.MessageData) (protocol.PartitionReceipt, error) {
	return c.PublishPartitioned(name, protocol.AutoPartition, data)
}

func (c *Client) PublishPartitioned(name string, id uint32, data protocol.MessageData) (protocol.PartitionReceipt, error) {
	b, err := protocol.EncodePublish(protocol.PublishRequest{
		Topic: name,
		Data:  data,
	})
	if err != nil {
		return protocol.PartitionReceipt{}, err
	}
	response, err := c.partitionRequest(protocol.OpPublishPartition, id, b)
	if err != nil {
		return protocol.PartitionReceipt{}, err
	}
	receipt, err := protocol.DecodePartitionReceipt(response.Payload)
	if err == nil && id != protocol.AutoPartition && receipt.Partition != id {
		return protocol.PartitionReceipt{}, protocol.ErrInvalidMessagingPayload
	}
	return receipt, err
}

func (c *Client) PartitionOffsets(name string, id uint32) (protocol.Offsets, error) {
	b, err := protocol.EncodeTopic(name)
	if err != nil {
		return protocol.Offsets{}, err
	}
	response, err := c.partitionRequest(protocol.OpPartitionOffsets, id, b)
	if err != nil {
		return protocol.Offsets{}, err
	}
	return protocol.DecodeOffsets(response.Payload)
}

func (c *Client) readPartitionMessage(op protocol.Opcode, name string, id uint32, offset uint64) (*protocol.Message, error) {
	b, err := protocol.EncodeReadAt(name, offset)
	if err != nil {
		return nil, err
	}
	response, err := c.partitionRequest(op, id, b)
	if err != nil {
		return nil, err
	}
	m, err := protocol.DecodeFetch(response.Payload)
	if err == nil && (m == nil || m.Receipt.Sequence != offset) {
		return nil, protocol.ErrInvalidMessagingPayload
	}
	return m, err
}

func (c *Client) ReadPartitionAt(name string, id uint32, offset uint64) (*protocol.Message, error) {
	return c.readPartitionMessage(protocol.OpPartitionReadAt, name, id, offset)
}

func (c *Client) ReadBatch(req protocol.BatchRequest) ([]*protocol.Message, error) {
	b, err := protocol.EncodeBatchRequest(req)
	if err != nil {
		return nil, err
	}
	response, err := c.request(protocol.OpPartitionBatch, b)
	if err != nil {
		return nil, err
	}
	messages, err := protocol.DecodeBatch(response.Payload)
	if err != nil {
		return nil, err
	}
	if len(messages) > int(req.Limit) || (len(messages) > 0 && messages[0].Receipt.Sequence != req.Offset) {
		return nil, protocol.ErrInvalidMessagingPayload
	}
	return messages, err
}

func (c *Client) ReceivePartition(name string, id uint32) (*PartitionDelivery, error) {
	b, err := protocol.EncodeTopic(name)
	if err != nil {
		return nil, err
	}
	response, err := c.partitionRequest(protocol.OpPartitionClaim, id, b)
	if err != nil {
		return nil, err
	}
	lease, err := protocol.DecodeLease(response.Payload)
	if err != nil || lease == nil {
		return nil, err
	}

	ref := protocol.DeliveryRef{
		Topic:  name,
		Offset: lease.Offset,
		Token:  lease.Token,
	}
	b, err = protocol.EncodeDeliveryRef(ref)
	if err != nil {
		return nil, err
	}
	response, err = c.partitionRequest(protocol.OpPartitionDelivery, id, b)
	if err != nil {
		return nil, err
	}
	m, err := protocol.DecodeFetch(response.Payload)
	if err != nil || m == nil || m.Receipt.Sequence != lease.Offset {
		return nil, protocol.ErrInvalidMessagingPayload
	}
	return &PartitionDelivery{
		Ref: protocol.PartitionRef{
			Partition: id,
			Ref:       ref,
		},
		Lease:   *lease,
		Message: m,
	}, nil
}

func (c *Client) AckPartition(ref protocol.PartitionRef) error {
	b, err := protocol.EncodeDeliveryRef(ref.Ref)
	if err != nil {
		return err
	}
	return c.partitionCommand(protocol.OpPartitionAck, ref.Partition, b)
}

func (c *Client) NackPartition(ref protocol.PartitionRef, reason string) error {
	b, err := protocol.EncodeNack(ref.Ref, reason)
	if err != nil {
		return err
	}
	return c.partitionCommand(protocol.OpPartitionNack, ref.Partition, b)
}

func (c *Client) CommitOffset(req protocol.CommitRequest) (protocol.Offsets, error) {
	b, err := protocol.EncodeCommit(req)
	if err != nil {
		return protocol.Offsets{}, err
	}
	response, err := c.request(protocol.OpCommitOffset, b)
	if err != nil {
		return protocol.Offsets{}, err
	}
	offsets, err := protocol.DecodeOffsets(response.Payload)
	if err == nil && offsets.Cursor != req.Next {
		return protocol.Offsets{}, protocol.ErrInvalidMessagingPayload
	}
	return offsets, err
}

func (c *Client) PartitionDLQNext(name string, id uint32, start uint64) (*protocol.DeadLetterInfo, error) {
	b, err := protocol.EncodeReadAt(name, start)
	if err != nil {
		return nil, err
	}
	response, err := c.partitionRequest(protocol.OpPartitionDLQNext, id, b)
	if err != nil {
		return nil, err
	}
	return protocol.DecodeDeadLetterInfo(response.Payload)
}

func (c *Client) PartitionDLQRead(name string, id uint32, offset uint64) (*protocol.Message, error) {
	return c.readPartitionMessage(protocol.OpPartitionDLQRead, name, id, offset)
}
