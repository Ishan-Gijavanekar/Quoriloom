package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/config"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/logger"
	"github.com/Ishan-Gijavanekar/Quoriloom/internal/server"
)

func main() {
	if err := run(); err != nil {
		slog.Error("broker terminated", "error", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String(
		"config",
		"configs/broker.yaml",
		"path to broker configuration file",
	)

	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	log := logger.New(cfg.Logging).With(
		"broker_id", cfg.Broker.ID,
	)
	slog.SetDefault(log)
	log.Info("initializing quoriloom broker")

	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	defer stop()

	listener, err := net.Listen("tcp", cfg.Server.Address)
	if err != nil {
		return fmt.Errorf("start TCP listener: %w", err)
	}

	tcpServer, err := server.New(log, cfg.Server)
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("initiliaze TCP server: %w", err)
	}
	if err := tcpServer.Serve(ctx, listener); err != nil {
		return err
	}

	log.Info("broker shutdown completed")
	return nil
}
