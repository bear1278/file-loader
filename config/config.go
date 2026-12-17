package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/spf13/viper"
)

// Config holds the knobs users can tune in config.yaml. Durations are written
// as strings there (e.g. "30s"), sizes in whole megabytes.
type Config struct {
	Timeout             time.Duration `mapstructure:"timeout"`
	ChunkSize           int           `mapstructure:"chunk_size_mb"`
	MaxConcurrentChunks int           `mapstructure:"max_concurrent_chunks"`
	RetryDelay          time.Duration `mapstructure:"retry_delay"`
	MaxRetries          int           `mapstructure:"max_retries"`
}

// Init reads config.yaml, validates it and converts the chunk size from
// megabytes to bytes. Callers get a ready-to-use Config or an error
// explaining exactly which value is wrong.
func Init() (*Config, error) {
	var config Config
	if err := ParseConfig(&config); err != nil {
		return nil, err
	}
	if config.RetryDelay < 0 {
		return nil, errors.New("retry_delay must be greater or equal to zero")
	}
	if config.Timeout < 0 {
		return nil, errors.New("timeout must be greater or equal to zero")
	}
	if config.ChunkSize <= 0 {
		return nil, errors.New("chunk_size_mb must be greater than zero")
	}
	if config.MaxConcurrentChunks <= 0 {
		return nil, errors.New("max_concurrent_chunks must be greater than zero")
	}
	if config.MaxRetries < 1 {
		return nil, errors.New("max_retries must be at least 1")
	}

	config.ChunkSize *= 1024 * 1024
	return &config, nil
}

// ParseConfig looks for config.yaml in the working directory first, then in
// ./config, so the shipped default works when running from the repo root.
func ParseConfig(cfg *Config) error {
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
