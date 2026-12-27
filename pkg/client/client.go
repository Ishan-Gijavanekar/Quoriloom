package client

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

var ErrClientClosed = errors.New("client is closed")

type Client struct {
	conn          net.Conn
	codec         *protocol.Codec
	timeout       time.Duration
	mu            sync.Mutex
	nextRequestID uint32
	closed        bool
}

func Dial(address string, timeout time.Duration) (*Client, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("timeout must be greater than zero")
	}
	conn, err := net.DialTimeout("tcp", address, timeout)
	if err != nil {
		return nil, fmt.Errorf("connect to broker: %w", err)
	}

	codec, err := protocol.NewCodec(protocol.DefaultMaxPayloadSize)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	client := &Client{
		conn:    conn,
		codec:   codec,
		timeout: timeout,
	}

	if err := client.handshake(); err != nil {
		_ = client.Close()

		return nil, fmt.Errorf("broker handshake failed: %w", err)
	}

	return client, nil
}

func (c *Client) handshake() error {
	response, err := c.request(protocol.OpHandshake, nil)
	if err != nil {
		return err
	}

	if len(response.Payload) != 4 {
		return protocol.ErrInvalidFrame
	}
	maxPayloadSize := binary.BigEndian.Uint32(response.Payload)
	if maxPayloadSize < 256 {
		return protocol.ErrInvalidPayloadLimit
	}

	codec, err := protocol.NewCodec(maxPayloadSize)
	if err != nil {
		return err
	}
	c.codec = codec
	return nil
}

func (c *Client) Ping() error {
	response, err := c.request(protocol.OpPing, nil)
	if err != nil {
		return err
	}
	if string(response.Payload) != "PONG" {
		_ = c.Close()

		return fmt.Errorf("unexpected Ping response")
	}

	return nil
}

func (c *Client) Echo(payload []byte) ([]byte, error) {
	response, err := c.request(protocol.OpEcho, payload)
	if err != nil {
		return nil, err
	}

	return response.Payload, nil
}

func (c *Client) Disconnect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}

	response, err := c.requestLocked(protocol.OpDisconnect, nil)
	closedErr := c.closeLocked()
	if err != nil {
		return err
	}
	if len(response.Payload) != 0 {
		return protocol.ErrInvalidFrame
	}

	return closedErr
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.closeLocked()
}

func (c *Client) closeLocked() error {
	if c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

func (c *Client) request(opcode protocol.Opcode, payload []byte) (*protocol.Frame, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.requestLocked(opcode, payload)
}

func (c *Client) requestLocked(opcode protocol.Opcode, payload []byte) (*protocol.Frame, error) {
	if c.closed {
		return nil, ErrClientClosed
	}
	c.nextRequestID++
	if c.nextRequestID == 0 {
		c.nextRequestID++
	}

	requestID := c.nextRequestID
	request := protocol.NewRequest(opcode, requestID, payload)
	if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		_ = c.closeLocked()
		return nil, err
	}

	if err := c.codec.WriteFrame(c.conn, request); err != nil {
		if !errors.Is(err, protocol.ErrPayloadTooLarge) {
			_ = c.closeLocked()
		}
		return nil, fmt.Errorf("send request: %w", err)
	}

	response, err := c.codec.ReadFrame(c.conn)
	if err != nil {
		_ = c.closeLocked()
		return nil, fmt.Errorf("read response: %w", err)
	}

	if !response.IsResponse() || response.RequestID != requestID || response.Opcode != opcode {
		_ = c.closeLocked()
		return nil, fmt.Errorf("invalid or mismatched broker response")
	}

	if response.IsError() {
		remoteError, err := protocol.ParseRemoteError(response.Payload)
		if err != nil {
			_ = c.closeLocked()
			return nil, err
		}
		return nil, remoteError
	}

	return response, nil
}
