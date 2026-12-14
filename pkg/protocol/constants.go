package protocol

const (
	MagicNumber uint16 = 0x514c
	Version     uint8  = 1

	HeaderSize   = 16
	ChecksunSize = 4
	MinFrameSize = HeaderSize + ChecksunSize

	DefaultMaxPaylaodSize  = 1024 * 1024
	AbsoluteMaxPayloadSize = 16 * 1024 * 1024
)

type Flags uint16

const (
	FlagResponse Flags = 1 << iota
	FlagError
)

const SupportedFlags = FlagResponse | FlagError

func (f Flags) Has(flag Flags) bool {
	return f&flag == flag
}
