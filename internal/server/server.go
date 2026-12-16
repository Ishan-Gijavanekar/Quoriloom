package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/broker"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/config"
	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
)

type Server struct {
	logger         *slog.Logger
	maxConnections int
	maxPayloadSize uint32
	readTimeout    time.Duration
	writeTimeout   time.Duration
	codec          *protocol.Codec
	engine         *broker.Broker
}

func New(logger *slog.Logger, cfg config.ServerConfig, engine *broker.Broker) (*Server, error) {
	if engine == nil || engine.MaxPayload() != cfg.MaxPayloadBytes {
		return nil, fmt.Errorf("invalid broker engine or mismatched payload limit")
	}

	if cfg.MaxConnections <= 0 || cfg.MaxPayloadBytes < 256 || cfg.ReadTimeoutSeconds <= 0 ||
		cfg.ReadTimeoutSeconds > 3600 || cfg.WriteTimeoutSeconds <= 0 || cfg.WriteTimeoutSeconds > 3600 {
		return nil, fmt.Errorf("invalid server configuration")
	}

	codec, err := protocol.NewCodec(cfg.MaxPayloadBytes)
	if err != nil {
		return nil, err
	}

	return &Server{
		logger:         logger,
		maxConnections: cfg.MaxConnections,
		maxPayloadSize: cfg.MaxPayloadBytes,
		readTimeout:    time.Duration(cfg.ReadTimeoutSeconds) * time.Second,
		writeTimeout:   time.Duration(cfg.WriteTimeoutSeconds) * time.Second,
		codec:          codec,
		engine:         engine,
	}, nil
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	var (
		mu          sync.Mutex
		wg          sync.WaitGroup
		connections = make(map[net.Conn]struct{})
	)

	stop := context.AfterFunc(ctx, func() {
		_ = listener.Close()
	})
	defer stop()

	defer func() {
		_ = listener.Close()

		mu.Lock()
		for conn := range connections {
			_ = conn.Close()
		}
		mu.Unlock()

		wg.Wait()
		s.logger.Info("TCP server stopped")
	}()

	s.logger.Info("TCP server started",
		"address", listener.Addr().String(),
		"max_connections", s.maxConnections,
	)

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept connection: %w", err)
		}

		mu.Lock()
		if len(connections) >= s.maxConnections {
			mu.Unlock()
			s.logger.Warn(
				"connection limit excedded",
				"remote address", conn.RemoteAddr().String(),
			)

			_ = conn.Close()
			continue
		}

		connections[conn] = struct{}{}
		activeConnections := len(connections)
		mu.Unlock()

		s.logger.Info(
			"client connected",
			"remote address", conn.RemoteAddr().String(),
			"active connections", activeConnections,
		)

		wg.Add(5)

		go func(conn net.Conn) {
			defer wg.Done()

			defer func() {
				_ = conn.Close()

				mu.Lock()
				delete(connections, conn)
				active := len(connections)
				mu.Unlock()
				s.logger.Info(
					"client dosconnected",
					"remote address", conn.RemoteAddr().String(),
					"active connection", active,
				)
			}()

			s.handleConnection(conn)
		}(conn)
	}
}
