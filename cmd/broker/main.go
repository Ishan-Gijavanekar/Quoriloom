package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ishan-Gijavanekar/Quoriloom/internal/broker"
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

func run() (result error) {
	path := flag.String("config", "configs/broker.yaml", "path to broker configuration file")
	flag.Parse()
	cfg, err := config.Load(*path)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	log := logger.New(cfg.Logging).With("broker_id", cfg.Broker.ID)
	slog.SetDefault(log)
	opts, err := cfg.Storage.Options(cfg.Server.MaxPayloadBytes)
	if err != nil {
		return err
	}

	deliveryOpts, err := cfg.Delivery.Options()
	if err != nil {
		return err
	}
	partitionOpts, err := cfg.Partitioning.Options()
	if err != nil {
		return err
	}

	engine, err := broker.OpenPartitioned(cfg.Messaging.Limits(), cfg.Server.MaxPayloadBytes, opts, deliveryOpts, partitionOpts)
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}

	defer func() {
		result = errors.Join(result, engine.Close())
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listerner, err := net.Listen("tcp", cfg.Server.Address)
	if err != nil {
		return err
	}

	defer listerner.Close()

	srv, err := server.New(log, cfg.Server, engine)
	if err != nil {
		return err
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		engine.RunMaintenance(ctx, func(err error) {
			log.Error("storage maintanance failed", "error", err)
		})
	}()

	log.Info("persistent broker initialized", "data_directory", opts.Directory, "sync_mode", opts.SyncMode)
	err = srv.Serve(ctx, listerner)
	stop()
	<-done

	return err
}
