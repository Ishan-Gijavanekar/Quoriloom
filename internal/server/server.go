package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
)

type Server struct {
	logger         *slog.Logger
	maxConnections int
}

func New(logger *slog.Logger, maxConnections int) *Server {
	return &Server{
		logger:         logger,
		maxConnections: maxConnections,
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	bytesTransformed, err := io.Copy(conn, conn)

	if err != nil {
		s.logger.Debug("connection ended", "remote _address", conn.LocalAddr().String(),
			"error", err,
		)
	}

	s.logger.Debug(
		"connection processed",
		"remote_address", conn.RemoteAddr().String(),
		"bytes_transformed", bytesTransformed,
	)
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
