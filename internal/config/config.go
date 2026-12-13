package config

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
	BrokerConfig *BrokerConfig
	ServerConfig *ServerConfig
	LoggerConfig *LoggerConfig
}
