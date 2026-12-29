package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

var (
	ErrInvalidMagic        = errors.New("invalid protocol magic number")
	ErrUnsupportedVersion  = errors.New("unsupported protocol version")
	ErrInvalidFlags        = errors.New("invalid frame flags")
	ErrInvalidRequestID    = errors.New("request id must be non zero")
	ErrInvalidReserved     = errors.New("reserved field must be zero")
	ErrPayloadTooLarge     = errors.New("payload exceeds maximum size")
	ErrChecksumMismatch    = errors.New("frame checksum mismatch")
	ErrInvalidFrame        = errors.New("invalid protocol frame")
	ErrInvalidPayloadLimit = errors.New("invalid maximum payload limit")
)

type ErrorCode uint16

const (
	CodeUnknownOperation  ErrorCode = 1000
	CodeHandshakeRequired ErrorCode = 1001
	CodeAlreadyHandshaken ErrorCode = 1002
	CodeInvalidPayload     ErrorCode = 1003
	CodeInvalidRequest    ErrorCode = 1004
	CodeInternalError     ErrorCode = 1005
)

type RemoteError struct {
	Code    ErrorCode
	Message string
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("broker error %d: %s", e.Code, e.Message)
}

func NewErrorResponse(request *Frame, code ErrorCode, message string) *Frame {
	payload := make([]byte, 2+len(message))
	binary.BigEndian.PutUint16(payload[:2], uint16(code))

	copy(payload[2:], message)
	response := NewResponse(request, payload)
	response.Flags |= FlagError

	return response
}

func ParseRemoteError(payload []byte) (*RemoteError, error) {
	if len(payload) < 2 {
		return nil, ErrInvalidFrame
	}

	return &RemoteError{
		Code:    ErrorCode(binary.BigEndian.Uint16(payload[:2])),
		Message: string(payload[2:]),
	}, nil
}
