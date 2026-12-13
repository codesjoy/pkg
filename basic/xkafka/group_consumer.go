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
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/router"
	rtgroup "github.com/codesjoy/pkg/basic/xkafka/internal/runtime/group"
	xsarama "github.com/codesjoy/pkg/basic/xkafka/internal/transport/sarama"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
	cretry "github.com/codesjoy/pkg/basic/xkafka/middleware/consume/retry"
)

// GroupConsumer wraps a Sarama consumer group with ordered shard processing.
type GroupConsumer struct {
	cfg                    GroupConsumerConfig
	useDefaultKeyExtractor bool
	group                  sarama.ConsumerGroup
	dlq                    *xsarama.DLQWriter
	closeOnce              sync.Once
	closeErr               error
}

// NewGroupConsumer creates a configured Sarama consumer-group wrapper.
func NewGroupConsumer(cfg GroupConsumerConfig) (*GroupConsumer, error) {
	useDefaultKey := cfg.KeyExtractor == nil
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	group, err := xsarama.NewConsumerGroup(cfg.Brokers, cfg.GroupID, cfg.SaramaConfig)
	if err != nil {
		return nil, err
	}

	dlq, err := newDLQWriter(cfg.Brokers, cfg.SaramaConfig, cfg.DLQ)
	if err != nil {
		_ = group.Close()
		return nil, err
	}

	return &GroupConsumer{
		cfg:                    cfg,
		useDefaultKeyExtractor: useDefaultKey,
		group:                  group,
		dlq:                    dlq,
	}, nil
}

// Consume starts consuming in a rebalance-safe loop with pre-compiled middleware chains.
func (c *GroupConsumer) Consume(ctx context.Context, business consume.HandlerFunc) error {
	var err error
	if ctx, err = prepareConsumeCall(c == nil, "group consumer is nil", ctx, business); err != nil {
		return err
	}

	resolveChain := c.compileTopicChainResolver(business)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		h := rtgroup.NewHandler(rtgroup.Config{
			ShardCount:             c.cfg.ShardCount,
			ShardQueueSize:         c.cfg.ShardQueueSize,
			ExtractLogicalKey:      router.ConsumeKeyExtractor(c.cfg.KeyExtractor),
			UseDefaultKeyExtractor: c.useDefaultKeyExtractor,
			ShardForKey:            c.routeShard,
			BuildChain:             c.buildConsumeChain,
			ChainForTopic:          resolveChain,
			Business:               business,
		})
		err := c.group.Consume(ctx, c.cfg.Topics, h)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("consume group: %w", err)
		}

		if fatalErr := h.FatalErr(); fatalErr != nil {
			return fatalErr
		}
	}
}

// Close releases consumer-group and owned DLQ producer.
func (c *GroupConsumer) Close() error {
	if c == nil {
		return nil
	}

	c.closeOnce.Do(func() {
		var errs []error
		if c.group != nil {
			if err := c.group.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if c.dlq != nil {
			if err := c.dlq.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		c.closeErr = errors.Join(errs...)
	})

	return c.closeErr
}

func (c *GroupConsumer) compileTopicChainResolver(
	business consume.HandlerFunc,
) rtgroup.ChainResolverFunc {
	defaultChain := c.buildConsumeChain("", business)
	if len(c.cfg.TopicHandlers) == 0 {
		return func(string) consume.HandlerFunc {
			return defaultChain
		}
	}

	topicChains := make(map[string]consume.HandlerFunc, len(c.cfg.TopicHandlers))
	for topic := range c.cfg.TopicHandlers {
		topicChains[topic] = c.buildConsumeChain(topic, business)
	}
	return func(topic string) consume.HandlerFunc {
		if chain, ok := topicChains[topic]; ok {
			return chain
		}
		return defaultChain
	}
}

func (c *GroupConsumer) buildConsumeChain(
	topic string,
	business consume.HandlerFunc,
) consume.HandlerFunc {
	return consume.Compose(c.handlersForTopic(topic), business)
}

func (c *GroupConsumer) handlersForTopic(topic string) []consume.Handler {
	selected := c.cfg.GlobalHandlers
	if topicCfg, ok := c.cfg.TopicHandlers[topic]; ok {
		selected = selectTopicHandlers(selected, topicCfg.Mode, topicCfg.Handlers)
	}

	handlers := baseConsumeHandlers(
		c.cfg.Logger,
		c.cfg.LoggerHandlerEnabled,
		cretry.New(
			c.cfg.RetryConfig,
			c.cfg.ExhaustedPolicy,
			c.cfg.FailureHook,
			c.cfg.Logger,
			c.dlq,
		),
		len(selected),
	)
	return append(handlers, selected...)
}

func (c *GroupConsumer) extractLogicalKey(msg *sarama.ConsumerMessage) (string, error) {
	return extractConsumeLogicalKey(c.cfg.KeyExtractor, msg)
}

func (c *GroupConsumer) routeShard(logicalKey string) int {
	return router.ShardForKey(logicalKey, c.cfg.ShardCount)
}

func newDLQWriter(
	brokers []string,
	saramaCfg *sarama.Config,
	dlqCfg *DLQConfig,
) (*xsarama.DLQWriter, error) {
	if dlqCfg == nil {
		return nil, nil
	}

	return xsarama.NewDLQWriter(xsarama.DLQWriterConfig{
		Topic:    dlqCfg.Topic,
		Producer: dlqCfg.Producer,
		Brokers:  brokers,
		Config:   saramaCfg,
	})
}
