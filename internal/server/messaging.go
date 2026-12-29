package server

import (
	"errors"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/broker"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/dlq"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

func (s *Server) handleMessaging(owner protocol.DeliveryToken, r *protocol.Frame) *protocol.Frame {
	var payload []byte
	var err error
	switch r.Opcode {
	case protocol.OpCreateTopic, protocol.OpDeleteTopic:
		var name string
		name, err = protocol.DecodeTopic(r.Payload)
		if err == nil {
			switch r.Opcode {
			case protocol.OpCreateTopic:
				err = s.engine.CreateTopic(name)
			case protocol.OpDeleteTopic:
				err = s.engine.DeleteTopic(name)
			}
		}
	case protocol.OpPublish:
		var req protocol.PublishRequest
		req, err = protocol.DecodePublish(r.Payload)
		if err == nil {
			var receipt protocol.Receipt
			receipt, err = s.engine.Publish(req)
			if err == nil {
				payload = protocol.EncodeReceipt(receipt)
			}
		}
	case protocol.OpListTopics:
		var req protocol.ListRequest
		req, err = protocol.DecodeListRequest(r.Payload)
		if err == nil {
			var page protocol.TopicPage
			page, err = s.engine.ListTopics(req)
			if err == nil {
				payload = protocol.EncodeTopicPage(page)
			}
		}
	case protocol.OpReadAt:
		var name string
		var offset uint64
		name, offset, err = protocol.DecodeReadAt(r.Payload)
		if err == nil {
			var m *protocol.Message
			m, err = s.engine.ReadAt(name, offset)
			if err == nil {
				payload = protocol.EncodeFetch(m)
			}
		}
	case protocol.OpOffsets:
		var name string
		name, err = protocol.DecodeTopic(r.Payload)
		if err == nil {
			var o protocol.Offsets
			o, err = s.engine.Offsets(name)
			if err == nil {
				payload = protocol.EncodeOffsets(o)
			}
		}
	case protocol.OpFetch:
		err = broker.ErrManualAck
	case protocol.OpClaim:
		var name string
		name, err = protocol.DecodeTopic(r.Payload)
		if err == nil {
			var lease *protocol.Lease
			lease, err = s.engine.Claim(owner, name)
			if err == nil {
				payload = protocol.EncodeLease(lease)
			}
		}
	case protocol.OpReadDelivery, protocol.OpAck:
		var ref protocol.DeliveryRef
		ref, err = protocol.DecodeDeliveryRef(r.Payload)
		if err == nil {
			if r.Opcode == protocol.OpAck {
				err = s.engine.Ack(owner, ref)
			} else {
				var m *protocol.Message
				m, err = s.engine.ReadDelivery(owner, ref)
				if err == nil {
					payload = protocol.EncodeFetch(m)
				}
			}
		}
	case protocol.OpNack:
		var ref protocol.DeliveryRef
		var reason string
		ref, reason, err = protocol.DecodeNack(r.Payload)
		if err == nil {
			err = s.engine.Nack(owner, ref, reason)
		}
	case protocol.OpDLQNext, protocol.OpDLQRead:
		var name string
		var offset uint64
		name, offset, err = protocol.DecodeReadAt(r.Payload)
		if err == nil {
			if r.Opcode == protocol.OpDLQNext {
				var info *protocol.DeadLetterInfo
				info, err = s.engine.DLQNext(name, offset)
				if err == nil {
					payload = protocol.EncodeDeadLetterInfo(info)
				}
			} else {
				var m *protocol.Message
				m, err = s.engine.DLQRead(name, offset)
				if err == nil {
					payload = protocol.EncodeFetch(m)
				}
			}
		}
	default:
		return protocol.NewErrorResponse(r, protocol.CodeUnknownOperation, "operation is not allowed")
	}
	if err != nil {
		return s.messagingError(r, err)
	}

	return protocol.NewResponse(r, payload)
}

func (s *Server) messagingError(r *protocol.Frame, err error) *protocol.Frame {
	code := protocol.CodeInternalError
	text := "internal broker error"
	switch {
	case errors.Is(err, protocol.ErrInvalidMessagingPayload):
		code = protocol.CodeInvalidPayload
		text = "invalid messaging payload"
	case errors.Is(err, protocol.ErrPayloadTooLarge):
		code = protocol.CodeInvalidPayload
		text = "message exceeds frame payload limit"
	case errors.Is(err, broker.ErrTopicExists):
		code = protocol.CodeTopicExists
		text = err.Error()
	case errors.Is(err, broker.ErrTopicNotFound):
		code = protocol.CodeTopicNotFound
		text = err.Error()
	case errors.Is(err, broker.ErrTopicNotEmpty):
		code = protocol.CodeTopicNotEmpty
		text = err.Error()
	case errors.Is(err, broker.ErrQueueFull):
		code = protocol.CodeQueueFull
		text = err.Error()
	case errors.Is(err, broker.ErrBrokerFull):
		code = protocol.CodeBrokerFull
		text = err.Error()
	case errors.Is(err, broker.ErrTopicLimit):
		code = protocol.CodeTopicLimit
		text = err.Error()
	case errors.Is(err, broker.ErrOffsetOutOfRange):
		code = protocol.CodeOffsetOutOfRange
		text = "offset out of range"
	case errors.Is(err, broker.ErrLowDisk):
		code = protocol.CodeLowDisk
		text = "filesystem free-space reserve reached"
	case errors.Is(err, broker.ErrStorageUnavailable), errors.Is(err, broker.ErrClosed):
		code = protocol.CodeStorageUnavailable
		text = "storage unavailable"
		s.logger.Error("storage unavailable", "error", err)
	case errors.Is(err, broker.ErrManualAck):
		code = protocol.CodeManualAckRequired
		text = err.Error()
	case errors.Is(err, broker.ErrStaleDelivery):
		code = protocol.CodeStaleDelivery
		text = err.Error()
	case errors.Is(err, broker.ErrDeliveryCredit):
		code = protocol.CodeDeliveryCredit
		text = err.Error()
	case errors.Is(err, broker.ErrDLQFull):
		code = protocol.CodeDLQFull
		text = err.Error()
	case errors.Is(err, dlq.ErrNotFound):
		code = protocol.CodeDLQNotFound
		text = err.Error()
	case errors.Is(err, broker.ErrInvalidPartition):
		code = protocol.CodeInvalidPartition
		text = err.Error()
	case errors.Is(err, broker.ErrPartitionRequired):
		code = protocol.CodePartitionRequired
		text = err.Error()
	case errors.Is(err, broker.ErrPartitionLimit):
		code = protocol.CodePartitionLimit
		text = err.Error()
	case errors.Is(err, broker.ErrInvalidCommit):
		code = protocol.CodeInvalidCommit
		text = err.Error()
	case errors.Is(err, broker.ErrBatchTooSmall):
		code = protocol.CodeBatchTooSmall
		text = err.Error()
	default:
		s.logger.Error("messaging operation failed", "error", err, "opcode", r.Opcode.String())
	}
	return protocol.NewErrorResponse(r, code, text)
}
