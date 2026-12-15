package protocol

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

type Codec struct {
	MaxPayloadSize uint32
}

func NewCodec(maxPayloadSize uint32) (*Codec, error) {
	if maxPayloadSize == 0 || maxPayloadSize > AbsoluteMaxPayloadSize {
		return nil, ErrInvalidPayloadLimit
	}

	return &Codec{
		MaxPayloadSize: maxPayloadSize,
	}, nil
}

func (c *Codec) ReadFrame(reader io.Reader) (*Frame, error) {
	var header [HeaderSize]byte
	_, err := io.ReadFull(reader, header[:])
	if err != nil {
		return nil, fmt.Errorf("read from header: %w", err)
	}

	magic := binary.BigEndian.Uint16(header[0:2])
	if magic != MagicNumber {
		return nil, ErrInvalidMagic
	}
	if header[2] != Version {
		return nil, ErrUnsupportedVersion
	}

	opcode := Opcode(header[3])
	requestID := binary.BigEndian.Uint32(header[4:8])

	flags := Flags(binary.BigEndian.Uint16(header[8:10]))
	reserved := binary.BigEndian.Uint16(header[10:12])
	payloadLength := binary.BigEndian.Uint32(header[12:16])

	if reserved != 0 {
		return nil, ErrInvalidReserved
	}

	if err := validateFrameFields(requestID, flags); err != nil {
		return nil, err
	}

	if payloadLength > c.MaxPayloadSize {
		return nil, ErrPayloadTooLarge
	}

	payload := make([]byte, int(payloadLength))
	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, fmt.Errorf("read frame payload: %w", err)
	}

	var checksumBytes [ChecksumSize]byte
	if _, err := io.ReadFull(reader, checksumBytes[:]); err != nil {
		return nil, fmt.Errorf("error frame checksum: %w", err)
	}
	expectedChecksum := binary.BigEndian.Uint32(checksumBytes[:])
	actualChecksum := calculateChecksum(header[:], payload)
	if expectedChecksum != actualChecksum {
		return nil, ErrChecksumMismatch
	}

	return &Frame{
		Opcode:    opcode,
		RequestID: requestID,
		Flags:     flags,
		Payload:   payload,
	}, nil
}

func (c *Codec) WriteFrame(writer io.Writer, frame *Frame) error {
	if frame == nil {
		return ErrInvalidFrame
	}
	if err := validateFrameFields(frame.RequestID, frame.Flags); err != nil {
		return err
	}
	if uint64(len(frame.Payload)) > uint64(c.MaxPayloadSize) {
		return ErrPayloadTooLarge
	}

	var header [HeaderSize]byte
	binary.BigEndian.PutUint16(header[0:2], MagicNumber)
	header[2] = Version
	header[3] = byte(frame.Opcode)
	binary.BigEndian.PutUint32(header[4:8], frame.RequestID)
	binary.BigEndian.PutUint16(header[8:10], uint16(frame.Flags))
	binary.BigEndian.PutUint32(header[12:16], uint32(len(frame.Payload)))

	checksum := calculateChecksum(header[:], frame.Payload)
	var checksumBytes [ChecksumSize]byte
	binary.BigEndian.PutUint32(checksumBytes[:], checksum)

	if err := writeFull(writer, header[:]); err != nil {
		return fmt.Errorf("write frame header: %w", err)
	}
	if err := writeFull(writer, frame.Payload); err != nil {
		return fmt.Errorf("write frame payload: %w", err)
	}
	if err := writeFull(writer, checksumBytes[:]); err != nil {
		return fmt.Errorf("write frame checksum: %w", err)
	}

	return nil
}

func validateFrameFields(requestID uint32, flags Flags) error {
	if requestID == 0 {
		return ErrInvalidRequestID
	}

	if flags&^SupportedFlags != 0 {
		return ErrInvalidFlags
	}

	if flags.Has(FlagError) &&
		!flags.Has(FlagResponse) {
		return ErrInvalidFlags
	}

	return nil
}

func calculateChecksum(header []byte, payload []byte) uint32 {
	checksum := crc32.Update(0, crc32.IEEETable, header)

	return crc32.Update(checksum, crc32.IEEETable, payload)
}

func writeFull(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if n < 0 || n > len(data) {
			return io.ErrShortWrite
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}

	return nil
}
