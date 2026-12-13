// Copyright 2022 The codesjoy Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package xkafka

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
	cretry "github.com/codesjoy/pkg/basic/xkafka/middleware/consume/retry"
)

// PartitionConsumerConfig configures PartitionConsumer.
type PartitionConsumerConfig struct {
	Brokers   []string
	Topic     string
	Partition int32

	SaramaConfig *sarama.Config

	ShardCount     int
	ShardQueueSize int

	GlobalHandlers []consume.Handler

	KeyExtractor KeyExtractor

	Logger               *slog.Logger
	LoggerHandlerEnabled *bool

	RetryConfig     RetryConfig
	ExhaustedPolicy ExhaustedPolicy
	DLQ             *DLQConfig
	FailureHook     FailureHook

	OffsetStore   OffsetStore
	InitialOffset int64
	Reconnect     BackoffConfig
}

func defaultPartitionConsumerConfig() PartitionConsumerConfig {
	var cfg PartitionConsumerConfig
	cfg.applyDefaults()
	_ = cfg.ensureDependencies()
	cfg.RetryConfig = cretry.DefaultConfig()
	cfg.ExhaustedPolicy = ExhaustedPolicyBlock
	cfg.Reconnect = defaultPartitionReconnectBackoff()
	return cfg
}

func defaultPartitionReconnectBackoff() BackoffConfig {
	return BackoffConfig{
		InitialBackoff: DefaultPartitionReconnectInitialBackoff,
		MaxBackoff:     DefaultPartitionReconnectMaxBackoff,
		Multiplier:     DefaultPartitionReconnectMultiplier,
	}
}

func normalizeBackoff(cfg BackoffConfig) BackoffConfig {
	normalized := cfg
	if normalized.InitialBackoff <= 0 {
		normalized.InitialBackoff = DefaultPartitionReconnectInitialBackoff
	}
	if normalized.MaxBackoff <= 0 {
		normalized.MaxBackoff = DefaultPartitionReconnectMaxBackoff
	}
	if normalized.MaxBackoff < normalized.InitialBackoff {
		normalized.MaxBackoff = normalized.InitialBackoff
	}
	if normalized.Multiplier <= 0 {
		normalized.Multiplier = DefaultPartitionReconnectMultiplier
	}
	if normalized.Multiplier < 1 {
		normalized.Multiplier = 1
	}
	return normalized
}

func validateBackoff(cfg BackoffConfig) error {
	if cfg.InitialBackoff <= 0 {
		return fmt.Errorf("initial reconnect backoff must be > 0, got %s", cfg.InitialBackoff)
	}
	if cfg.MaxBackoff <= 0 {
		return fmt.Errorf("max reconnect backoff must be > 0, got %s", cfg.MaxBackoff)
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		return fmt.Errorf(
			"max reconnect backoff (%s) must be >= initial reconnect backoff (%s)",
			cfg.MaxBackoff,
			cfg.InitialBackoff,
		)
	}
	if cfg.Multiplier < 1 {
		return fmt.Errorf("reconnect multiplier must be >= 1, got %f", cfg.Multiplier)
	}
	return nil
}

// Validate normalizes and validates partition consumer config.
func (cfg *PartitionConsumerConfig) Validate() error {
	if cfg == nil {
		return errors.New("partition consumer config is nil")
	}

	cfg.applyDefaults()
	cfg.normalizeInputs()

	if err := cfg.validateRequiredFields(); err != nil {
		return err
	}
	if err := cfg.ensureDependencies(); err != nil {
		return err
	}
	if err := normalizeConsumeExhaustedPolicy(&cfg.ExhaustedPolicy); err != nil {
		return err
	}
	if err := normalizeConsumeRetryConfig(&cfg.RetryConfig); err != nil {
		return err
	}
	if err := validateConsumeDLQConfig(cfg.ExhaustedPolicy, cfg.DLQ); err != nil {
		return err
	}
	cfg.Reconnect = normalizeBackoff(cfg.Reconnect)
	return validateBackoff(cfg.Reconnect)
}

func (cfg *PartitionConsumerConfig) applyDefaults() {
	applyDefaultInt(&cfg.ShardCount, DefaultShardCount)
	applyDefaultInt(&cfg.ShardQueueSize, DefaultShardQueueSize)
	if cfg.InitialOffset == 0 {
		cfg.InitialOffset = sarama.OffsetOldest
	}
	applyDefaultBool(&cfg.LoggerHandlerEnabled, true)
}

func (cfg *PartitionConsumerConfig) normalizeInputs() {
	cfg.Brokers = normalizeStrings(cfg.Brokers)
	cfg.Topic = strings.TrimSpace(cfg.Topic)
}

func (cfg *PartitionConsumerConfig) validateRequiredFields() error {
	if len(cfg.Brokers) == 0 {
		return errors.New("brokers are required")
	}
	if cfg.Topic == "" {
		return errors.New("topic is required")
	}
	if cfg.Partition < 0 {
		return fmt.Errorf("partition must be >= 0, got %d", cfg.Partition)
	}
	if cfg.ShardCount <= 0 {
		return fmt.Errorf("shard count must be > 0, got %d", cfg.ShardCount)
	}
	if cfg.ShardQueueSize <= 0 {
		return fmt.Errorf("shard queue size must be > 0, got %d", cfg.ShardQueueSize)
	}
	if cfg.InitialOffset < sarama.OffsetOldest {
		return fmt.Errorf(
			"initial offset must be >= %d (or %d/%d), got %d",
			sarama.OffsetOldest,
			sarama.OffsetOldest,
			sarama.OffsetNewest,
			cfg.InitialOffset,
		)
	}
	return nil
}

func (cfg *PartitionConsumerConfig) ensureDependencies() error {
	if err := ensureConsumeDependencies(
		&cfg.KeyExtractor,
		&cfg.Logger,
		&cfg.SaramaConfig,
	); err != nil {
		return err
	}
	if cfg.OffsetStore == nil {
		cfg.OffsetStore = NewMemoryOffsetStore()
	}
	return nil
}
