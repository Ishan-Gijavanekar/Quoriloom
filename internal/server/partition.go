package server

import (
	"encoding/binary"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func (s *Server) handlePartition(owner protocol.DeliveryToken, request *protocol.Frame) *protocol.Frame {
	payload, err := s.partitionOperation(owner, request.Opcode, request.Payload)
	if err != nil {
		return s.messagingError(request, err)
	}
	return protocol.NewResponse(request, payload)
}

func (s *Server) partitionOperation(owner protocol.DeliveryToken, op protocol.Opcode, data []byte) ([]byte, error) {
	switch op {
	case protocol.OpDescribeTopic:
		name, err := protocol.DecodeTopic(data)
		if err != nil {
			return nil, err
		}
		count, err := s.engine.DescribeTopic(name)
		if err != nil {
			return nil, err
		}
		return binary.BigEndian.AppendUint32(nil, count), nil

	case protocol.OpCommitOffset:
		req, err := protocol.DecodeCommit(data)
		if err != nil {
			return nil, err
		}
		offsets, err := s.engine.CommitOffset(owner, req)
		if err != nil {
			return nil, err
		}
		return protocol.EncodeOffsets(offsets), nil

	case protocol.OpPartitionBatch:
		req, err := protocol.DecodeBatchRequest(data)
		if err != nil {
			return nil, err
		}
		return s.engine.ReadBatch(req)
	}

	id, rest, err := protocol.SplitPartition(data)
	if err != nil {
		return nil, err
	}

	switch op {
	case protocol.OpCreatePartitioned:
		name, err := protocol.DecodeTopic(rest)
		if err != nil {
			return nil, err
		}
		return nil, s.engine.CreatePartitionedTopic(name, id)

	case protocol.OpPublishPartition:
		req, err := protocol.DecodePublish(rest)
		if err != nil {
			return nil, err
		}
		receipt, err := s.engine.PublishPartition(req, id)
		if err != nil {
			return nil, err
		}
		return protocol.EncodePartitionReceipt(receipt), nil

	case protocol.OpPartitionOffsets, protocol.OpPartitionClaim:
		name, err := protocol.DecodeTopic(rest)
		if err != nil {
			return nil, err
		}
		if op == protocol.OpPartitionOffsets {
			offsets, err := s.engine.PartitionOffsets(name, id)
			if err != nil {
				return nil, err
			}
			return protocol.EncodeOffsets(offsets), nil
		}
		lease, err := s.engine.ClaimPartition(owner, name, id)
		if err != nil {
			return nil, err
		}
		return protocol.EncodeLease(lease), nil

	case protocol.OpPartitionReadAt,
		protocol.OpPartitionDLQNext,
		protocol.OpPartitionDLQRead:

		name, offset, err := protocol.DecodeReadAt(rest)
		if err != nil {
			return nil, err
		}
		if op == protocol.OpPartitionDLQNext {
			info, err := s.engine.PartitionDLQNext(name, id, offset)
			if err != nil {
				return nil, err
			}
			return protocol.EncodeDeadLetterInfo(info), nil
		}
		var message *protocol.Message
		if op == protocol.OpPartitionDLQRead {
			message, err = s.engine.PartitionDLQRead(name, id, offset)
		} else {
			message, err = s.engine.ReadPartitionAt(name, id, offset)
		}
		if err != nil {
			return nil, err
		}
		return protocol.EncodeFetch(message), nil

	case protocol.OpPartitionDelivery, protocol.OpPartitionAck:
		ref, err := protocol.DecodeDeliveryRef(rest)
		if err != nil {
			return nil, err
		}
		partitionRef := protocol.PartitionRef{
			Partition: id,
			Ref:       ref,
		}
		if op == protocol.OpPartitionAck {
			return nil, s.engine.AckPartition(owner, partitionRef)
		}
		message, err := s.engine.ReadPartitionDelivery(owner, partitionRef)
		if err != nil {
			return nil, err
		}
		return protocol.EncodeFetch(message), nil

	case protocol.OpPartitionNack:
		ref, reason, err := protocol.DecodeNack(rest)
		if err != nil {
			return nil, err
		}
		partitionRef := protocol.PartitionRef{
			Partition: id,
			Ref:       ref,
		}
		return nil, s.engine.NackPartition(owner, partitionRef, reason)

	default:
		return nil, protocol.ErrInvalidMessagingPayload
	}
}
