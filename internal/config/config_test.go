package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad(t *testing.T) {
	t.Setenv("QUORILOOM_LISTEN_ADDRESS", "")

	path := filepath.Join(t.TempDir(), "broker.yaml")

	content := `
broker:
  id: test-broker

server:
  address: "127.0.0.1:7331"
  max_connections: 100

logging:
  level: debug
  format: json
`

	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Broker.ID != "test-broker" {
		t.Errorf("unexpected broker ID: %s", cfg.Broker.ID)
	}

	if cfg.Server.MaxConnections != 100 {
		t.Errorf("unexpected max connections")
	}

	if cfg.Logging.Level != "debug" {
		t.Errorf("unexpected logging level")
	}
}

func TestInvalidConfiguration(t *testing.T) {
	cfg := &Config{
		Broker: BrokerConfig{
			ID: "test-broker",
		},
		Server: ServerConfig{
			Address:        "127.0.0.1:7331",
			MaxConnections: -1,
		},
		Logging: LoggerConfig{
			Level:  "info",
			Format: "text",
		},
	}

	if err := cfg.Validate(); err == nil {
		t.Fatal("expected configuration validation error")
	}
}

func TestMessagingDefaultsAndValidation(t *testing.T) {
	t.Setenv("QUORILOOM_LISTEN_ADDRESS", "")
	path := filepath.Join(t.TempDir(), "broker.yaml")
	if err := os.WriteFile(path, []byte("broker:\n  id: test-broker\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Messaging != DefaultMessagingConfig() {
		t.Fatal("incorrect messaging defaults")
	}
	if err := os.WriteFile(path, []byte("messaging:\n  max_topics: 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("invalid messaging limits accepted")
	}
}
