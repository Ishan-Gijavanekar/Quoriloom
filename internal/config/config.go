package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

type BrokerConfig struct {
	ID string `yaml:"id"`
}

type ServerConfig struct {
	Address        string `yaml:"address"`
	MaxConnections int    `yaml:"max_connections"`
}

type LoggerConfig struct {
	Format string `yaml:"format"`
	Level  string `yaml:"level"`
}

type Config struct {
	Broker  BrokerConfig `yaml:"broker"`
	Server  ServerConfig `yaml:"server"`
	Logging LoggerConfig `yaml:"logging"`
}

func (c *Config) Validate() error {
	if strings.TrimSpace(c.Broker.ID) == "" {
		return fmt.Errorf("broker id cannot be empty")
	}

	_, port, err := net.SplitHostPort(c.Server.Address)
	if err != nil {
		return fmt.Errorf("Invalid server address: %w", err)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("invalid server port: %s", port)
	}

	if c.Server.MaxConnections <= 0 {
		return fmt.Errorf("max_connections must be greater than zero")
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
			Address:        "127.0.0.1:7331",
			MaxConnections: 1000,
		},
		Logging: LoggerConfig{
			Level:  "info",
			Format: "text",
		},
	}

	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)

	if err := decoder.Decode(cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	if address := os.Getenv("QUORILOOM_LISTEN_ADDRESS"); address != "" {
		cfg.Server.Address = address
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}
