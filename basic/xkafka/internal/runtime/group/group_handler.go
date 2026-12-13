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

package group

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/router"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

// BuildChainFunc builds one topic consume chain around the business handler.
type BuildChainFunc func(topic string, business consume.HandlerFunc) consume.HandlerFunc

// ChainResolverFunc resolves a pre-compiled consume chain for a topic without locking.
type ChainResolverFunc func(topic string) consume.HandlerFunc

// ShardRouter maps one logical key to a shard index.
type ShardRouter func(logicalKey string) int

// Config describes session runtime dependencies.
type Config struct {
	ShardCount     int
	ShardQueueSize int

	ExtractLogicalKey      router.ConsumeKeyExtractor
	UseDefaultKeyExtractor bool
	ShardForKey            ShardRouter
	BuildChain             BuildChainFunc
	ChainForTopic          ChainResolverFunc
	Business               consume.HandlerFunc
}

func (cfg Config) normalize() Config {
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = 1
	}
	if cfg.ShardQueueSize <= 0 {
		cfg.ShardQueueSize = 1
	}
	if cfg.ExtractLogicalKey == nil {
		cfg.UseDefaultKeyExtractor = true
		cfg.ExtractLogicalKey = router.DefaultConsumeKeyExtractor
	}
	if cfg.ShardForKey == nil {
		cfg.ShardForKey = func(key string) int {
			return router.ShardForKey(key, cfg.ShardCount)
		}
	}
	if cfg.BuildChain == nil {
		cfg.BuildChain = func(_ string, business consume.HandlerFunc) consume.HandlerFunc {
			return consume.Compose(nil, business)
		}
	}
	return cfg
}

// Handler implements Sarama ConsumerGroupHandler with sharded ordering.
type Handler struct {
	cfg Config

	runtimeMu sync.RWMutex
	runtime   *sessionRuntime
}

// NewHandler creates a runtime-backed consumer group handler.
func NewHandler(cfg Config) *Handler {
	return &Handler{cfg: cfg.normalize()}
}

// Setup initializes one consume session runtime.
func (h *Handler) Setup(session sarama.ConsumerGroupSession) error {
	rt := newSessionRuntime(h.cfg, session)

	h.runtimeMu.Lock()
	h.runtime = rt
	h.runtimeMu.Unlock()
	return nil
}

// Cleanup drains remaining buffered shard tasks (unless aborted by a fatal error
// or session cancellation) and returns fatal errors if present.
func (h *Handler) Cleanup(_ sarama.ConsumerGroupSession) error {
	rt := h.getRuntime()
	if rt == nil {
		return nil
	}

	rt.drain()
	if err := rt.FatalErr(); err != nil {
		return err
	}
	return nil
}

// ConsumeClaim routes each message from one partition claim into shard workers.
func (h *Handler) ConsumeClaim(
	_ sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	rt := h.getRuntime()
	if rt == nil {
		return errors.New("session runtime is not initialized")
	}

	claimTopic := claim.Topic()
	claimPartition := claim.Partition()
	claimTracker := rt.trackerFor(claimTopic, claimPartition)
	claimFallbackKey := router.FormatPartitionKey(claimTopic, claimPartition)

	var extractor router.ConsumeKeyExtractor
	if !h.cfg.UseDefaultKeyExtractor {
		extractor = h.cfg.ExtractLogicalKey
	}

	poolCtx := rt.pool.Context()
	shardCount := rt.pool.ShardCount()
	messages := claim.Messages()

	for {
		select {
		case <-poolCtx.Done():
			if err := rt.FatalErr(); err != nil {
				return err
			}
			if errors.Is(poolCtx.Err(), context.Canceled) {
				return nil
			}
			return poolCtx.Err()
		case msg, ok := <-messages:
			if !ok {
				if err := rt.FatalErr(); err != nil {
					return err
				}
				return nil
			}
			if msg == nil {
				continue
			}

			tracker := claimTracker
			fallbackKey := claimFallbackKey
			if msg.Topic != claimTopic || msg.Partition != claimPartition {
				tracker = rt.trackerFor(msg.Topic, msg.Partition)
				fallbackKey = ""
			}
			tracker.Observe(msg.Offset)

			logicalKey, err := router.ExtractConsumeKey(extractor, msg, fallbackKey)
			if err != nil {
				err = fmt.Errorf("extract logical key: %w", err)
				rt.abort(err)
				return err
			}

			shard := h.cfg.ShardForKey(logicalKey)
			if shard < 0 || shard >= shardCount {
				err = fmt.Errorf(
					"invalid shard index %d for key %q with shard count %d",
					shard,
					logicalKey,
					shardCount,
				)
				rt.abort(err)
				return err
			}

			msgCtx := &consume.MessageContext{
				Message:    msg,
				LogicalKey: logicalKey,
				Shard:      shard,
				ReceivedAt: time.Now(),
			}

			if err := rt.pool.Enqueue(shard, queuedMessage{
				tracker: tracker,
				msgCtx:  msgCtx,
			}); err != nil {
				if fatalErr := rt.FatalErr(); fatalErr != nil {
					return fatalErr
				}
				if errors.Is(err, context.Canceled) {
					return nil
				}
				return err
			}
		}
	}
}

// FatalErr returns fatal processing error in this consume session.
func (h *Handler) FatalErr() error {
	rt := h.getRuntime()
	if rt == nil {
		return nil
	}
	return rt.FatalErr()
}

func (h *Handler) getRuntime() *sessionRuntime {
	h.runtimeMu.RLock()
	rt := h.runtime
	h.runtimeMu.RUnlock()
	return rt
}
