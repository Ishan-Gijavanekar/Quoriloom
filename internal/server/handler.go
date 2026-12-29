package server

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

type session struct {
	handshaken bool
	owner      protocol.DeliveryToken
}

func (s *Server) handleConnection(conn net.Conn) {
	state := &session{}
	log := s.logger.With("remote_address", conn.RemoteAddr().String())

	if _, err := rand.Read(state.owner[:]); err != nil || state.owner == (protocol.DeliveryToken{}) {
		log.Error("could not initialize the delivery owner")
		return
	}
	defer func() {
		if err := s.engine.ReleaseOwner(state.owner); err != nil {
			log.Error("release consumer delivaries", "owner", err)
		}
	}()

	for {
		if err := conn.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			log.Debug("Failed to set read deadline", "error", err)
			return
		}
		request, err := s.codec.ReadFrame(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Debug("failed to read protocol frame", "error", err)
				return
			}
			return
		}

		if request.Flags != 0 {
			log.Warn("unexpected client frame flags", "flags", request.Flags)
			return
		}

		log.Debug(
			"protocol request received", "opcode", request.Opcode.String(),
			"request_id", request.RequestID, "payload size", len(request.Payload),
		)
		response, disconnect := s.handleRequst(state, request)

		if err := conn.SetWriteDeadline(time.Now().Add(s.writeTimeout)); err != nil {
			return
		}

		if err := s.codec.WriteFrame(conn, response); err != nil {
			log.Debug("failed to write protocol response", "error", err)
			return
		}

		if disconnect {
			return
		}
	}
}

func (s *Server) handleRequst(state *session, request *protocol.Frame) (*protocol.Frame, bool) {
	if !state.handshaken && request.Opcode != protocol.OpHandshake {
		return protocol.NewErrorResponse(request, protocol.CodeHandshakeRequired, "handshake must be completed first"), false
	}

	switch request.Opcode {
	case protocol.OpHandshake:
		if state.handshaken {
			return protocol.NewErrorResponse(request, protocol.CodeAlreadyHandshaken, "handshake a;ready completed"), false
		}
		if len(request.Payload) != 0 {
			return protocol.NewErrorResponse(request, protocol.CodeInvalidPayload, "handshake payload must be empty"), false
		}
		payload := make([]byte, 4)
		binary.BigEndian.PutUint32(payload, s.maxPayloadSize)
		state.handshaken = true
		return protocol.NewResponse(request, payload), false
	case protocol.OpPing:
		if len(request.Payload) != 0 {
			return protocol.NewErrorResponse(request, protocol.CodeInvalidPayload, "ping payload must be empty"), false
		}
		return protocol.NewResponse(request, []byte("PONG")), false
	case protocol.OpEcho:
		return protocol.NewResponse(request, request.Payload), false
	case protocol.OpDisconnect:
		if len(request.Payload) != 0 {
			return protocol.NewErrorResponse(request, protocol.CodeInvalidPayload, "disconnect payload must be empty"), false
		}
		return protocol.NewResponse(request, nil), true
	case protocol.OpCreateTopic, protocol.OpDeleteTopic, protocol.OpListTopics, protocol.OpPublish, protocol.OpFetch, protocol.OpReadAt,
		protocol.OpOffsets, protocol.OpClaim, protocol.OpReadDelivery, protocol.OpAck, protocol.OpNack,
		protocol.OpDLQNext, protocol.OpDLQRead:
		return s.handleMessaging(state.owner, request), false
	case protocol.OpCreatePartitioned,
		protocol.OpDescribeTopic,
		protocol.OpPublishPartition,
		protocol.OpPartitionOffsets,
		protocol.OpPartitionReadAt,
		protocol.OpPartitionBatch,
		protocol.OpPartitionClaim,
		protocol.OpPartitionDelivery,
		protocol.OpPartitionAck,
		protocol.OpPartitionNack,
		protocol.OpCommitOffset,
		protocol.OpPartitionDLQNext,
		protocol.OpPartitionDLQRead:
		return s.handlePartition(state.owner, request), false
	default:
		return protocol.NewErrorResponse(request, protocol.CodeUnknownOperation, "operation not supported"), false
	}
}
