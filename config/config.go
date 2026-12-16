package config

import (
	"errors"
	"fmt"
	"github.com/spf13/viper"
	"time"
)

type Config struct {
	Timeout             time.Duration `mapstructure:"timeout"`
	ChunkSize           int           `mapstructure:"chunk_size_mb"`
	MaxConcurrentChunks int           `mapstructure:"max_concurrent_chunks"`
	RetryDelay          time.Duration `mapstructure:"retry_delay"`
	MaxRetries          int           `mapstructure:"max_retries"`
}

func Init() (*Config, error) {
	var config Config
	if err := ParseEnv(&config); err != nil {
		return nil, err
	}
	if config.RetryDelay < 0 {
		return nil, errors.New("retry delay must be greater or equal to zero")
	}
	if config.Timeout < 0 {
		return nil, errors.New("timeout must be greater or equal to zero")
	}
	if config.ChunkSize <= 0 {
		return nil, errors.New("chunk size must be greater to zero")
	}
	if config.MaxConcurrentChunks <= 0 {
		return nil, errors.New("MaxConcurrentChunks must be greater 0")
	}
	if config.MaxRetries < 1 {
		return nil, errors.New("MaxRetries must be greater to 1")
	}

	config.ChunkSize = config.ChunkSize * 1024 * 1024
	return &config, nil
}

func ParseEnv(cfg *Config) error {
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath(".")
	viper.AddConfigPath("./config")
	if err := viper.ReadInConfig(); err != nil {
		return fmt.Errorf("read config: %w", err)
	}
	if err := viper.Unmarshal(cfg); err != nil {
		return fmt.Errorf("unmarshal config: %w", err)
	}
	return nil

}
