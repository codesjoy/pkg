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

package partition

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/backoff"
	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/router"
	"github.com/codesjoy/pkg/basic/xkafka/internal/runtime/shardpool"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

// BuildChainFunc builds one topic consume chain around the business handler.
type BuildChainFunc func(topic string, business consume.HandlerFunc) consume.HandlerFunc

// Config controls partition-mode consume runtime.
type Config struct {
	Topic     string
	Partition int32

	ShardCount     int
	ShardQueueSize int

	InitialOffset int64
	OffsetStore   OffsetStore

	ReconnectInitialBackoff time.Duration
	ReconnectMaxBackoff     time.Duration
	ReconnectMultiplier     float64

	ExtractLogicalKey      router.ConsumeKeyExtractor
	UseDefaultKeyExtractor bool
	BuildChain             BuildChainFunc
	Logger                 *slog.Logger
}

// Runner manages one topic+partition consume loop with auto reconnect.
type Runner struct {
	consumer sarama.Consumer
	cfg      Config
}

// NewRunner creates a partition-mode runner.
func NewRunner(consumer sarama.Consumer, cfg Config) *Runner {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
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
	if cfg.BuildChain == nil {
		cfg.BuildChain = func(_ string, business consume.HandlerFunc) consume.HandlerFunc {
			return consume.Compose(nil, business)
		}
	}
	return &Runner{consumer: consumer, cfg: cfg}
}

// Consume starts one partition consume loop and auto reconnects on transient failures.
func (r *Runner) Consume(ctx context.Context, business consume.HandlerFunc) error {
	if r == nil {
		return errors.New("partition runner is nil")
	}
	if business == nil {
		return consume.ErrNilHandlerFunc
	}
	if ctx == nil {
		ctx = context.Background()
	}

	chain := r.cfg.BuildChain(r.cfg.Topic, business)
	fallbackKey := router.FormatPartitionKey(r.cfg.Topic, r.cfg.Partition)

	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		progressed, fatal, err := r.consumeOnce(ctx, chain, fallbackKey)
		if err == nil || fatal {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if progressed {
			attempt = 1
		}

		wait := backoff.Exponential(
			r.cfg.ReconnectInitialBackoff,
			r.cfg.ReconnectMaxBackoff,
			r.cfg.ReconnectMultiplier,
			attempt,
		)
		if r.cfg.Logger.Enabled(ctx, slog.LevelWarn) {
			r.cfg.Logger.LogAttrs(
				ctx,
				slog.LevelWarn,
				"xkafka partition consume retrying",
				slog.String("topic", r.cfg.Topic),
				slog.Int64("partition", int64(r.cfg.Partition)),
				slog.Int("attempt", attempt),
				slog.Duration("backoff", wait),
				slog.String("error", err.Error()),
			)
		}

		if waitErr := backoff.Wait(ctx, wait); waitErr != nil {
			return waitErr
		}
	}
}

func (r *Runner) consumeOnce(
	ctx context.Context,
	chain consume.HandlerFunc,
	fallbackKey string,
) (progressed bool, fatal bool, err error) {
	startOffset, err := r.loadStartOffset(ctx)
	if err != nil {
		return false, false, err
	}

	pc, err := r.consumer.ConsumePartition(r.cfg.Topic, r.cfg.Partition, startOffset)
	if err != nil {
		return false, false, fmt.Errorf("consume partition: %w", err)
	}
	defer pc.AsyncClose()

	committer := newOffsetCommitter(r.cfg.Topic, r.cfg.Partition, r.cfg.OffsetStore)
	pool := shardpool.New(
		ctx,
		r.cfg.ShardCount,
		r.cfg.ShardQueueSize,
		func(workerCtx context.Context, msgCtx *consume.MessageContext) error {
			if err := chain(workerCtx, msgCtx); err != nil {
				if errors.Is(err, context.Canceled) && workerCtx.Err() != nil {
					return nil
				}
				return err
			}
			return committer.markDone(workerCtx, msgCtx.Message.Offset)
		},
	)
	defer pool.Shutdown()

	var extractor router.ConsumeKeyExtractor
	if !r.cfg.UseDefaultKeyExtractor {
		extractor = r.cfg.ExtractLogicalKey
	}

	poolCtx := pool.Context()
	messages := pc.Messages()
	errCh := pc.Errors()

	for {
		select {
		case <-poolCtx.Done():
			fatalErr := pool.FatalErr()
			return progressed, fatalErr != nil, pool.ErrorOr(poolCtx.Err())
		case msg, ok := <-messages:
			if !ok {
				pool.Drain()
				fatalErr := pool.FatalErr()
				return progressed, fatalErr != nil, pool.ErrorOr(
					errors.New("partition consumer messages channel closed"),
				)
			}
			if msg == nil {
				continue
			}

			progressed = true
			committer.observe(msg.Offset)

			logicalKey, extractErr := router.ExtractConsumeKey(extractor, msg, fallbackKey)
			if extractErr != nil {
				wrapped := fmt.Errorf("extract logical key: %w", extractErr)
				pool.Abort(wrapped)
				return progressed, true, wrapped
			}

			shard := router.ShardForKey(logicalKey, r.cfg.ShardCount)
			msgCtx := &consume.MessageContext{
				Message:    msg,
				LogicalKey: logicalKey,
				Shard:      shard,
				ReceivedAt: time.Now(),
			}

			if enqueueErr := pool.Enqueue(shard, msgCtx); enqueueErr != nil {
				fatalErr := pool.FatalErr()
				return progressed, fatalErr != nil, pool.ErrorOr(enqueueErr)
			}
		case consumeErr, ok := <-errCh:
			if !ok || consumeErr == nil {
				continue
			}
			return progressed, false, fmt.Errorf("partition consumer error: %w", consumeErr.Err)
		}
	}
}

func (r *Runner) loadStartOffset(ctx context.Context) (int64, error) {
	nextOffset, found, err := r.cfg.OffsetStore.Load(ctx, r.cfg.Topic, r.cfg.Partition)
	if err != nil {
		return 0, fmt.Errorf("load offset: %w", err)
	}
	if found {
		return nextOffset, nil
	}
	return r.cfg.InitialOffset, nil
}
