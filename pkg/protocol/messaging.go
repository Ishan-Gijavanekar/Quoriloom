package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	MaxTopicName   = 128
	MaxKeySize     = 256
	MaxHeaders     = 16
	MaxHeaderName  = 64
	MaxHeaderValue = 1024
	MaxListPage    = 128
	FetchOverhead  = 33
)

const (
	CodeTopicExsists ErrorCode = 1100 + iota
	CodeTopicNotFound
	CodeTopicNotEmpty
	CodeQueueFull
	CodeBrokerFull
	CodeTopicLimit
)

var ErrInvalidMessagingPayload = errors.New("invalid messaging payload")

type Header struct {
	Name  string
	Value []byte
}

type MessageData struct {
	Key     []byte
	Headers []Header
	Body    []byte
}

type Receipt struct {
	ID          [16]byte
	Sequence    uint64
	TimestampNS int64
}

type Message struct {
	Receipt Receipt
	Data    MessageData
}

type PublishRequest struct {
	Topic string
	Data  MessageData
}

type ListRequest struct {
	After string
	Limit uint16
}

type TopicPage struct {
	Names []string
	More  bool
}

func validName(name string, limit int) bool {
	if len(name) == 0 || len(name) > limit || name == "." || name == ".." {
		return false
	}
	for _, b := range []byte(name) {
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '.' || b == '_' || b == '-') {
			return false
		}
	}

	return true
}

func ValidateTopic(name string) error {
	if !validName(name, MaxTopicName) {
		return fmt.Errorf("%s: invalid topic name", name)
	}
	return nil
}

func ValidateData(d MessageData) error {
	if len(d.Key) > MaxKeySize || len(d.Headers) > MaxHeaders || len(d.Body) > 16*1024*1024 {
		return ErrInvalidMessagingPayload
	}
	seen := make(map[string]struct{}, len(d.Headers))
	for _, h := range d.Headers {
		if !validName(h.Name, MaxHeaderName) || len(h.Value) > MaxHeaderValue {
			return ErrInvalidMessagingPayload
		}
		if _, ok := seen[h.Name]; ok {
			return ErrInvalidMessagingPayload
		}
		seen[h.Name] = struct{}{}
	}
	return nil
}

func DataSize(d MessageData) int {
	n := 2 + len(d.Key) + 2 + 4 + len(d.Body)
	for _, h := range d.Headers {
		n += 2 + len(h.Name) + 2 + len(h.Value)
	}
	return n
}

func appendShort(b, v []byte) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(v)))
	return append(b, v...)
}

func appendData(b []byte, d MessageData) []byte {
	b = appendShort(b, d.Key)
	b = binary.BigEndian.AppendUint16(b, uint16(len(d.Headers)))
	for _, h := range d.Headers {
		b = appendShort(b, []byte(h.Name))
		b = appendShort(b, h.Value)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(d.Body)))
	return append(b, d.Body...)
}

type parser struct {
	b   []byte
	bad bool
}

func (p *parser) take(n int) []byte {
	if p.bad || n < 0 || n > len(p.b) {
		p.bad = true
		return nil
	}
	v := p.b[:n]
	p.b = p.b[n:]
	return v
}

func (p *parser) u8() byte {
	b := p.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}

func (p *parser) u16() uint16 {
	b := p.take(2)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}

func (p *parser) u32() uint32 {
	b := p.take(4)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}

func (p *parser) u64() uint64 {
	b := p.take(8)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (p *parser) short(limit int) []byte {
	n := int(p.u16())
	if n > limit {
		p.bad = true
		return nil
	}
	return p.take(n)
}

func (p *parser) done() bool {
	return !p.bad && len(p.b) == 0
}

func (p *parser) data() MessageData {
	d := MessageData{
		Key: p.short(MaxKeySize),
	}
	count := int(p.u16())
	if p.bad || count > MaxHeaders {
		p.bad = true
		return d
	}
	d.Headers = make([]Header, 0, count)
	for i := 0; i < count; i++ {
		d.Headers = append(d.Headers, Header{
			Name:  string(p.short(MaxHeaderName)),
			Value: p.short(MaxHeaderValue),
		})
	}
	size := p.u32()
	if p.bad || uint64(size) > uint64(len(p.b)) || size > 16*1024*1024 {
		p.bad = true
		return d
	}
	d.Body = p.take(int(size))
	return d
}

func EncodeTopic(name string) ([]byte, error) {
	if err := ValidateTopic(name); err != nil {
		return nil, err
	}
	return appendShort(nil, []byte(name)), nil
}

func DecodeTopic(b []byte) (string, error) {
	p := parser{b: b}
	name := string(p.short(MaxTopicName))
	if !p.done() {
		return "", ErrInvalidMessagingPayload
	}
	return name, ValidateTopic(name)
}

func EncodePublish(r PublishRequest) ([]byte, error) {
	b, err := EncodeTopic(r.Topic)
	if err != nil {
		return nil, err
	}
	if err = ValidateData(r.Data); err != nil {
		return nil, err
	}
	return appendData(b, r.Data), nil
}

func DecodePublish(b []byte) (PublishRequest, error) {
	p := parser{
		b: b,
	}
	r := PublishRequest{
		Topic: string(p.short(MaxTopicName)),
		Data:  p.data(),
	}
	if !p.done() {
		return PublishRequest{}, ErrInvalidMessagingPayload
	}
	if err := ValidateTopic(r.Topic); err != nil {
		return PublishRequest{}, err
	}
	if err := ValidateData(r.Data); err != nil {
		return PublishRequest{}, err
	}

	return r, nil
}

func EncodeReceipt(r Receipt) []byte {
	b := append([]byte(nil), r.ID[:]...)
	b = binary.BigEndian.AppendUint64(b, r.Sequence)
	return binary.BigEndian.AppendUint64(b, uint64(r.TimestampNS))
}

func (p *parser) receipt() Receipt {
	var r Receipt
	copy(r.ID[:], p.take(16))
	r.Sequence = p.u64()
	r.TimestampNS = int64(p.u64())
	return r
}

func DecodeReceipt(b []byte) (Receipt, error) {
	p := parser{b: b}
	r := p.receipt()
	if !p.done() {
		return Receipt{}, ErrInvalidMessagingPayload
	}
	return r, nil
}

func EncodeFetch(m *Message) []byte {
	if m == nil {
		return []byte{0}
	}
	b := append([]byte{1}, EncodeReceipt(m.Receipt)...)
	return appendData(b, m.Data)
}

func DecodeFetch(b []byte) (*Message, error) {
	p := parser{b: b}
	switch p.u8() {
	case 0:
		if p.done() {
			return nil, nil
		}
	case 1:
		m := &Message{
			Receipt: p.receipt(),
			Data:    p.data(),
		}
		if p.done() && ValidateData(m.Data) == nil {
			return m, nil
		}
	}
	return nil, ErrInvalidMessagingPayload
}

func EncodeListRequest(r ListRequest) ([]byte, error) {
	if r.Limit == 0 || r.Limit > MaxListPage || (r.After != "" && ValidateTopic(r.After) != nil) {
		return nil, ErrInvalidMessagingPayload
	}
	return binary.BigEndian.AppendUint16(appendShort(nil, []byte(r.After)), r.Limit), nil
}

func DecodeListRequest(b []byte) (ListRequest, error) {
	p := parser{b: b}
	r := ListRequest{
		After: string(p.short(MaxTopicName)),
		Limit: p.u16(),
	}
	if !p.done() {
		return ListRequest{}, ErrInvalidMessagingPayload
	}
	if _, err := EncodeListRequest(r); err != nil {
		return ListRequest{}, err
	}
	return r, nil
}

func EncodeTopicPage(page TopicPage) []byte {
	b := []byte{0}
	if page.More {
		b[0] = 1
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(page.Names)))
	for _, name := range page.Names {
		b = appendShort(b, []byte(name))
	}
	return b
}

func DecodeTopicPage(b []byte) (TopicPage, error) {
	p := parser{b: b}
	more := p.u8()
	count := int(p.u16())

	if p.bad || more > 1 || count > MaxListPage || (more == 1 && count == 0) {
		return TopicPage{}, ErrInvalidMessagingPayload
	}
	page := TopicPage{
		More:  more == 1,
		Names: make([]string, 0, count),
	}

	for i := 0; i < count; i++ {
		name := string(p.short(MaxTopicName))
		if ValidateTopic(name) != nil || (i > 0 && name <= page.Names[i-1]) {
			return TopicPage{}, ErrInvalidMessagingPayload
		}
		page.Names = append(page.Names, name)
	}
	if !p.done() {
		return TopicPage{}, ErrInvalidMessagingPayload
	}
	return page, nil
}
