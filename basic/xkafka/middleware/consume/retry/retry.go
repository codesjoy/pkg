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

package retry

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/backoff"
	pretry "github.com/codesjoy/pkg/basic/xkafka/internal/primitives/retry"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

const (
	// DefaultInitialBackoff is the first retry wait duration.
	DefaultInitialBackoff = 100 * time.Millisecond
	// DefaultMaxBackoff is the max retry wait duration.
	DefaultMaxBackoff = 10 * time.Second
	// DefaultMultiplier is the exponential retry multiplier.
	DefaultMultiplier = 2.0
	// InfiniteRetries means retry forever.
	InfiniteRetries = pretry.InfiniteRetries
)

// ExhaustedPolicy controls action when finite retries are exhausted.
type ExhaustedPolicy string

const (
	// ExhaustedPolicyBlock keeps retrying and blocks the shard.
	ExhaustedPolicyBlock ExhaustedPolicy = "block"
	// ExhaustedPolicyDLQCommit publishes to DLQ then allows commit.
	ExhaustedPolicyDLQCommit ExhaustedPolicy = "dlq_commit"
	// ExhaustedPolicyStop stops consumption and returns an error.
	ExhaustedPolicyStop ExhaustedPolicy = "stop"
)

// FailureStage marks current failure lifecycle stage.
type FailureStage string

const (
	// FailureStageRetry means a normal retry failure.
	FailureStageRetry FailureStage = "retry"
	// FailureStageExhausted means finite retries are exhausted.
	FailureStageExhausted FailureStage = "exhausted"
	// FailureStageDLQ means message is being or has been handled by DLQ flow.
	FailureStageDLQ FailureStage = "dlq"
	// FailureStageStop means consumer stops due to policy.
	FailureStageStop FailureStage = "stop"
)

// Config controls message retry behavior.
type Config = pretry.Config

// Event is emitted to FailureHook.
type Event struct {
	Message    *sarama.ConsumerMessage
	LogicalKey string
	Shard      int
	Attempt    int
	Err        error
	Stage      FailureStage
	Policy     ExhaustedPolicy
	WillRetry  bool
	Timestamp  time.Time
}

// FailureHook is called on retry/exhausted failure events.
type FailureHook func(context.Context, Event)

// DLQPublisher publishes exhausted messages to a dead-letter destination.
type DLQPublisher interface {
	Publish(context.Context, Event) error
}

// Middleware retries message handling and applies exhausted policies.
type Middleware struct {
	config       Config
	exhausted    ExhaustedPolicy
	failureHook  FailureHook
	logger       *slog.Logger
	dlqPublisher DLQPublisher
}

// New creates retry middleware.
func New(
	config Config,
	exhausted ExhaustedPolicy,
	failureHook FailureHook,
	logger *slog.Logger,
	dlqPublisher DLQPublisher,
) *Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	if exhausted == "" {
		exhausted = ExhaustedPolicyBlock
	}
	return &Middleware{
		config:       NormalizeConfig(config),
		exhausted:    exhausted,
		failureHook:  failureHook,
		logger:       logger,
		dlqPublisher: dlqPublisher,
	}
}

// Handle executes retries around downstream handlers.
func (m *Middleware) Handle(
	ctx context.Context,
	msg *consume.MessageContext,
	next consume.Next,
) error {
	if m == nil {
		return next(ctx, msg)
	}

	state := pretry.NewAttemptState(m.config)

	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if msg != nil {
			msg.Attempt = attempt
		}

		err := next(ctx, msg)
		if err == nil {
			return nil
		}

		exhausted, firstExhausted := state.Check(attempt)
		m.emitFailure(
			ctx,
			FailureStageRetry,
			msg,
			err,
			attempt,
			!exhausted || m.exhausted != ExhaustedPolicyStop,
		)
		if firstExhausted {
			m.emitFailure(
				ctx,
				FailureStageExhausted,
				msg,
				err,
				attempt,
				m.exhausted == ExhaustedPolicyBlock,
			)
		}

		if exhausted {
			switch m.exhausted {
			case ExhaustedPolicyDLQCommit:
				dlqErr := m.publishDLQ(ctx, msg, err, attempt)
				if dlqErr == nil {
					return nil
				}
				err = dlqErr
				m.logRetry(ctx, slog.LevelError, "xkafka dlq publish failed", msg, err, 0)
			case ExhaustedPolicyStop:
				stopErr := fmt.Errorf("handle message exhausted retries: %w", err)
				m.emitFailure(ctx, FailureStageStop, msg, stopErr, attempt, false)
				m.logRetry(ctx, slog.LevelError, "xkafka stop consuming message", msg, stopErr, 0)
				return stopErr
			case ExhaustedPolicyBlock:
			}
		}

		wait := state.Backoff(attempt)
		m.logRetry(ctx, slog.LevelWarn, "xkafka retrying message", msg, err, wait)
		if err := backoff.Wait(ctx, wait); err != nil {
			return err
		}
	}
}

// DefaultConfig returns recommended retry defaults.
func DefaultConfig() Config {
	return Config{
		MaxRetries:     InfiniteRetries,
		InitialBackoff: DefaultInitialBackoff,
		MaxBackoff:     DefaultMaxBackoff,
		Multiplier:     DefaultMultiplier,
	}
}

// NormalizeConfig fills zero-values with defaults.
func NormalizeConfig(cfg Config) Config {
	return pretry.NormalizeConfig(cfg, DefaultConfig())
}

// ValidateConfig validates retry settings.
func ValidateConfig(cfg Config) error {
	return pretry.ValidateConfig(cfg)
}

// IsRetryExhausted reports whether the current attempt reaches finite retry limits.
func IsRetryExhausted(cfg Config, attempt int) bool {
	return pretry.IsExhausted(cfg, attempt)
}

// Backoff returns retry backoff duration for the attempt.
func Backoff(cfg Config, attempt int) time.Duration {
	return pretry.Backoff(cfg, attempt)
}

func (m *Middleware) publishDLQ(
	ctx context.Context,
	msg *consume.MessageContext,
	handleErr error,
	attempt int,
) error {
	if m.dlqPublisher == nil {
		err := fmt.Errorf("dlq producer is not configured")
		m.emitFailure(ctx, FailureStageDLQ, msg, err, attempt, true)
		return err
	}

	event := m.newEvent(msg, handleErr, attempt, FailureStageDLQ, false)
	if err := m.dlqPublisher.Publish(ctx, event); err != nil {
		wrapped := fmt.Errorf("publish dlq message: %w", err)
		m.emitFailure(ctx, FailureStageDLQ, msg, wrapped, attempt, true)
		return wrapped
	}

	if m.failureHook != nil {
		m.failureHook(ctx, event)
	}
	return nil
}

func (m *Middleware) emitFailure(
	ctx context.Context,
	stage FailureStage,
	msg *consume.MessageContext,
	err error,
	attempt int,
	willRetry bool,
) {
	if m.failureHook == nil {
		return
	}
	m.failureHook(ctx, m.newEvent(msg, err, attempt, stage, willRetry))
}

func (m *Middleware) newEvent(
	msg *consume.MessageContext,
	err error,
	attempt int,
	stage FailureStage,
	willRetry bool,
) Event {
	event := Event{
		Attempt:   attempt,
		Err:       err,
		Stage:     stage,
		Policy:    m.exhausted,
		WillRetry: willRetry,
		Timestamp: time.Now(),
	}
	if msg == nil {
		return event
	}

	event.Message = msg.Message
	event.LogicalKey = msg.LogicalKey
	event.Shard = msg.Shard
	return event
}

func (m *Middleware) logRetry(
	ctx context.Context,
	level slog.Level,
	text string,
	msg *consume.MessageContext,
	err error,
	wait time.Duration,
) {
	if m.logger == nil || !m.logger.Enabled(ctx, level) {
		return
	}

	var attrs [8]slog.Attr
	n := 0
	if msg != nil && msg.Message != nil {
		attrs[0] = slog.String("topic", msg.Message.Topic)
		attrs[1] = slog.Int64("partition", int64(msg.Message.Partition))
		attrs[2] = slog.Int64("offset", msg.Message.Offset)
		attrs[3] = slog.String("logical_key", msg.LogicalKey)
		attrs[4] = slog.Int("shard", msg.Shard)
		attrs[5] = slog.Int("attempt", msg.Attempt)
		n = 6
	}
	if wait > 0 {
		attrs[n] = slog.Duration("backoff", wait)
		n++
	}
	if err != nil {
		attrs[n] = slog.String("error", err.Error())
		n++
	}
	m.logger.LogAttrs(ctx, level, text, attrs[:n]...)
}
