package protocol

type Frame struct {
	Opcode    Opcode
	RequestID uint32
	Flags     Flags
	Payload   []byte
}

func NewRequest(opcode Opcode, requestID uint32, payload []byte) *Frame {
	return &Frame{
		Opcode:    opcode,
		RequestID: requestID,
		Payload:   payload,
	}
}

func NewResponse(request *Frame, payload []byte) *Frame {
	return &Frame{
		Opcode:    request.Opcode,
		RequestID: request.RequestID,
		Flags:     FlagResponse,
		Payload:   payload,
	}
}

func (f *Frame) IsResponse() bool {
	return f.Flags.Has(FlagResponse)
}

func (f *Frame) IsError() bool {
	return f.Flags.Has(FlagError)
}
