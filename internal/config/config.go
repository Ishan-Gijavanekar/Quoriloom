package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/Ishan-Gijavanekar/Quoriloom/pkg/protocol"
	"go.yaml.in/yaml/v3"
)

type BrokerConfig struct {
	ID string `yaml:"id"`
}

type ServerConfig struct {
	Address             string `yaml:"address"`
	MaxConnections      int    `yaml:"max_connections"`
	MaxPayloadBytes     uint32 `yaml:"max_payload_bytes"`
	ReadTimeoutSeconds  int    `yaml:"read_timeout_seconds"`
	WriteTimeoutSeconds int    `yaml:"write_timeout_seconds"`
}

type LoggerConfig struct {
	Format string `yaml:"format"`
	Level  string `yaml:"level"`
}

type Config struct {
	Broker       BrokerConfig    `yaml:"broker"`
	Server       ServerConfig    `yaml:"server"`
	Logging      LoggerConfig    `yaml:"logging"`
	Messaging    MessagingConfig `yaml:"messaging"`
	Storage      StorageConfig   `yaml:"storage"`
	Delivery     DeliveryConfig  `yaml:"delivery"`
	Partitioning PartitionConfig `yaml:"partitioning"`
}

func (c *Config) Validate() error {
	if strings.TrimSpace(c.Broker.ID) == "" {
		return fmt.Errorf("broker id cannot be empty")
	}

	_, port, err := net.SplitHostPort(c.Server.Address)
	if err != nil {
		return fmt.Errorf("invalid server address: %w", err)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("invalid server port: %s", port)
	}
	if c.Server.MaxConnections <= 0 {
		return fmt.Errorf("max_connections must be greater than zero")
	}
	if c.Server.MaxPayloadBytes < 256 || c.Server.MaxPayloadBytes > protocol.AbsoluteMaxPayloadSize {
		return fmt.Errorf("max_payload_bytes must be between 256 and %d", protocol.AbsoluteMaxPayloadSize)
	}

	if c.Server.ReadTimeoutSeconds < 1 || c.Server.ReadTimeoutSeconds > 3600 {
		return fmt.Errorf("read_timeout_seconds must be between 1 and 3600")
	}

	if c.Server.WriteTimeoutSeconds < 1 || c.Server.WriteTimeoutSeconds > 3600 {
		return fmt.Errorf("write_timeout_seconds must be between 1 and 3600")
	}

	if err := c.Messaging.Limits().Validate(); err != nil {
		return fmt.Errorf("Invalid messaging configuration: %w", err)
	}

	switch c.Logging.Level {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("invalid logging level: %s", c.Logging.Level)
	}
	switch c.Logging.Format {
	case "text", "json":
	default:
		return fmt.Errorf("Invalid logging format: %s", c.Logging.Format)
	}

	opts, err := c.Storage.Options(c.Server.MaxPayloadBytes)
	if err != nil {
		return fmt.Errorf("invalid storage configuration: %w", err)
	}
	if opts.SegmentBytes > c.Messaging.MaxBytesPerTopic || opts.RetentionBytes > c.Messaging.MaxBytesPerTopic {
		return fmt.Errorf("storage segment or retention target exceeds topic quota")
	}

	if _, err := c.Delivery.Options(); err != nil {
		return fmt.Errorf("invalid delivery configuration: %w", err)
	}

	if _, err := c.Partitioning.Options(); err != nil {
		return fmt.Errorf("invalid partition configuration: %w", err)
	}

	return nil
}

func Load(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config: %w", err)
	}
	defer file.Close()

	cfg := &Config{
		Broker: BrokerConfig{
			ID: "broker-1",
		},
		Server: ServerConfig{
			Address:             "127.0.0.1:7331",
			MaxConnections:      1000,
			MaxPayloadBytes:     protocol.DefaultMaxPayloadSize,
			ReadTimeoutSeconds:  30,
			WriteTimeoutSeconds: 30,
		},
		Logging: LoggerConfig{
			Level:  "info",
			Format: "text",
		},
		Messaging:    DefaultMessagingConfig(),
		Storage:      DefaultStorageConfig(),
		Delivery:     DefaultDeliveryConfig(),
		Partitioning: DefaultPartitionConfig(),
	}

	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)

	if err := decoder.Decode(cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	if address := os.Getenv("QUORILOOM_LISTEN_ADDRESS"); address != "" {
		cfg.Server.Address = address
	}

	if dir := os.Getenv("QUORILOOM_DATA_DIR"); dir != "" {
		cfg.Storage.Directory = dir
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}
