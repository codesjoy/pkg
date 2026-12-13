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
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/backoff"
	primretry "github.com/codesjoy/pkg/basic/xkafka/internal/primitives/retry"
	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/router"
	rtproducer "github.com/codesjoy/pkg/basic/xkafka/internal/runtime/producer"
	xsarama "github.com/codesjoy/pkg/basic/xkafka/internal/transport/sarama"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
	plogger "github.com/codesjoy/pkg/basic/xkafka/middleware/produce/logger"
	pretry "github.com/codesjoy/pkg/basic/xkafka/middleware/produce/retry"
)

var (
	// ErrProducerClosed indicates producer is already closed.
	ErrProducerClosed = errors.New("producer is closed")
	// ErrNilProducerMessage indicates produce message is nil.
	ErrNilProducerMessage = errors.New("producer message is nil")
	// ErrProducerTopicRequired indicates topic cannot be resolved.
	ErrProducerTopicRequired = errors.New("producer topic is required")
	// ErrProducerDropped indicates retry policy dropped one message.
	ErrProducerDropped = pretry.ErrMessageDropped
)

// Producer wraps one Sarama SyncProducer with sync/batch/async capabilities.
type Producer struct {
	cfg    ProducerConfig
	sender *xsarama.SyncProducerSender

	defaultChain produce.HandlerFunc
	topicChains  map[string]produce.HandlerFunc
	chainsReady  bool

	runtimePtr atomic.Pointer[rtproducer.Runtime]
	runtimeMu  sync.Mutex
	closed     atomic.Bool

	closeOnce sync.Once
	closeErr  error
}

// NewProducer creates a configured producer wrapper.
// Async dispatch workers are initialized lazily on the first ProduceAsync call.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	sender, err := xsarama.NewSyncProducerSender(xsarama.SyncProducerConfig{
		Brokers:  cfg.Brokers,
		Config:   cfg.SaramaConfig,
		Producer: cfg.SyncProducer,
	})
	if err != nil {
		return nil, err
	}

	producer := &Producer{cfg: cfg, sender: sender}
	producer.initChains()
	return producer, nil
}

// Produce sends one message synchronously.
func (p *Producer) Produce(ctx context.Context, msg *produce.Message) (*produce.Result, error) {
	if p == nil {
		return nil, errors.New("producer is nil")
	}
	if p.closed.Load() {
		return nil, ErrProducerClosed
	}
	ctx = normalizeContext(ctx)

	prepared, err := p.prepareSyncMessage(msg)
	if err != nil {
		return nil, err
	}

	return p.executePreparedOnWorker(ctx, &prepared, 0)
}

// ProduceBatch sends messages sequentially and fails fast on first error.
// It is kept for compatibility and is not suitable for per-item acknowledgement
// flows such as xevent outbox relays.
func (p *Producer) ProduceBatch(
	ctx context.Context,
	msgs ...*produce.Message,
) ([]*produce.Result, error) {
	if p == nil {
		return nil, errors.New("producer is nil")
	}
	if p.closed.Load() {
		return nil, ErrProducerClosed
	}
	ctx = normalizeContext(ctx)
	if len(msgs) == 0 {
		return nil, nil
	}

	results := make([]*produce.Result, len(msgs))
	for i, msg := range msgs {
		result, err := p.Produce(ctx, msg)
		if err != nil {
			return results, fmt.Errorf("produce batch index %d: %w", i, err)
		}
		results[i] = result
	}
	return results, nil
}

// ProduceBatchReport sends messages and returns a per-item outcome vector.
// A top-level error is returned only for call-level failures such as a nil
// producer or a context that is already canceled before the call starts.
func (p *Producer) ProduceBatchReport(
	ctx context.Context,
	msgs ...*produce.Message,
) ([]produce.BatchItemResult, error) {
	if p == nil {
		return nil, errors.New("producer is nil")
	}
	if p.closed.Load() {
		return nil, ErrProducerClosed
	}
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, nil
	}

	if p.canUseBatchTransport(msgs) {
		return p.produceBatchTransport(ctx, msgs), nil
	}

	results := make([]produce.BatchItemResult, len(msgs))
	for i, msg := range msgs {
		if err := ctx.Err(); err != nil {
			for j := i; j < len(msgs); j++ {
				results[j].Err = err
			}
			return results, nil
		}

		result, err := p.Produce(ctx, msg)
		results[i] = produce.BatchItemResult{
			Result: result,
			Err:    err,
		}
	}
	return results, nil
}

// ProduceAsync queues one message into the lazily-initialized async runtime.
func (p *Producer) ProduceAsync(ctx context.Context, msg *produce.Message) (produce.Future, error) {
	if p == nil {
		return nil, errors.New("producer is nil")
	}
	ctx = normalizeContext(ctx)

	rt, err := p.getOrCreateRuntime()
	if err != nil {
		return nil, err
	}

	prepared, err := p.prepareAsyncMessage(msg)
	if err != nil {
		return nil, err
	}

	return rt.Submit(ctx, prepared)
}

// Close stops async runtime (if started) and closes owned producer.
func (p *Producer) Close() error {
	if p == nil {
		return nil
	}

	p.closeOnce.Do(func() {
		p.runtimeMu.Lock()
		p.closed.Store(true)
		rt := p.runtimePtr.Load()
		p.runtimeMu.Unlock()

		var errs []error
		if rt != nil {
			if err := rt.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if p.sender != nil {
			if err := p.sender.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		p.closeErr = errors.Join(errs...)
	})

	return p.closeErr
}

func (p *Producer) initChains() {
	p.defaultChain = p.buildProduceChain("", p.send)
	if len(p.cfg.TopicHandlers) > 0 {
		p.topicChains = make(map[string]produce.HandlerFunc, len(p.cfg.TopicHandlers))
		for topic := range p.cfg.TopicHandlers {
			p.topicChains[topic] = p.buildProduceChain(topic, p.send)
		}
	}
	p.chainsReady = true
}

func (p *Producer) chainForTopic(topic string) produce.HandlerFunc {
	if p.chainsReady {
		if len(p.topicChains) > 0 {
			if chain, ok := p.topicChains[topic]; ok {
				return chain
			}
		}
		return p.defaultChain
	}
	return p.buildProduceChain(topic, p.send)
}

func (p *Producer) getOrCreateRuntime() (*rtproducer.Runtime, error) {
	if p.closed.Load() {
		return nil, ErrProducerClosed
	}
	if rt := p.runtimePtr.Load(); rt != nil {
		return rt, nil
	}

	p.runtimeMu.Lock()
	defer p.runtimeMu.Unlock()

	if p.closed.Load() {
		return nil, ErrProducerClosed
	}
	if rt := p.runtimePtr.Load(); rt != nil {
		return rt, nil
	}

	rt, err := rtproducer.NewRuntime(rtproducer.Config{
		Mode:        toRuntimeDispatchMode(p.cfg.Dispatch.Mode),
		QueueSize:   p.cfg.Dispatch.QueueSize,
		ShardCount:  p.cfg.Dispatch.ShardCount,
		WorkerCount: p.cfg.Dispatch.WorkerCount,
		Execute:     p.executePreparedOnWorker,
		ClosedErr:   ErrProducerClosed,
	})
	if err != nil {
		return nil, err
	}
	p.runtimePtr.Store(rt)
	return rt, nil
}

func (p *Producer) executePreparedOnWorker(
	ctx context.Context,
	msg *produce.Message,
	worker int,
) (*produce.Result, error) {
	msgCtx := &produce.MessageContext{
		Message:     msg,
		DispatchKey: router.ProduceDispatchKey(msg),
		ReceivedAt:  time.Now(),
		Worker:      worker,
	}

	chain := p.chainForTopic(msg.Topic)
	result, err := chain(ctx, msgCtx)
	if err != nil {
		return nil, err
	}
	if result != nil && result.Attempt == 0 {
		result.Attempt = msgCtx.Attempt
	}
	return result, nil
}

// prepareSyncMessage performs a lightweight shallow copy of Message without
// duplicating Key/Value byte payloads on the synchronous blocking path.
func (p *Producer) prepareSyncMessage(msg *produce.Message) (produce.Message, error) {
	if msg == nil {
		return produce.Message{}, ErrNilProducerMessage
	}

	prepared := *msg
	if prepared.Topic == "" {
		prepared.Topic = p.cfg.DefaultTopic
	}
	if prepared.Topic == "" {
		return produce.Message{}, ErrProducerTopicRequired
	}

	// Isolate Headers slice header when custom handlers (e.g. trace injection)
	// may overwrite or append headers.
	if len(msg.Headers) > 0 && p.hasCustomHandlers(prepared.Topic) {
		headers := make([]sarama.RecordHeader, len(msg.Headers))
		copy(headers, msg.Headers)
		prepared.Headers = headers
	}
	return prepared, nil
}

func (p *Producer) prepareAsyncMessage(msg *produce.Message) (*produce.Message, error) {
	if msg == nil {
		return nil, ErrNilProducerMessage
	}

	prepared := cloneProducerMessage(msg)
	if prepared.Topic == "" {
		prepared.Topic = p.cfg.DefaultTopic
	}
	if prepared.Topic == "" {
		return nil, ErrProducerTopicRequired
	}
	return prepared, nil
}

func (p *Producer) hasCustomHandlers(topic string) bool {
	if topicCfg, ok := p.cfg.TopicHandlers[topic]; ok {
		if topicCfg.Mode == ChainModeReplace {
			return len(topicCfg.Handlers) > 0
		}
		return len(p.cfg.GlobalHandlers) > 0 || len(topicCfg.Handlers) > 0
	}
	return len(p.cfg.GlobalHandlers) > 0
}

func (p *Producer) canUseBatchTransport(msgs []*produce.Message) bool {
	if !p.cfg.BatchTransport || p.sender == nil {
		return false
	}
	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		topic := msg.Topic
		if topic == "" {
			topic = p.cfg.DefaultTopic
		}
		if topic != "" && p.hasCustomHandlers(topic) {
			return false
		}
	}
	return true
}

type batchPendingItem struct {
	origIdx int
	msg     *produce.Message
	state   primretry.AttemptState
}

func (p *Producer) produceBatchTransport(
	ctx context.Context,
	msgs []*produce.Message,
) []produce.BatchItemResult {
	start := time.Now()
	results := make([]produce.BatchItemResult, len(msgs))
	preparedStorage := make([]produce.Message, len(msgs))
	pending := make([]batchPendingItem, 0, len(msgs))
	pendingMsgs := make([]*produce.Message, 0, len(msgs))

	retryCfg := pretry.NormalizeConfig(p.cfg.RetryConfig)
	policy := p.cfg.ExhaustedPolicy
	if policy == "" {
		policy = ProducerExhaustedPolicyBlock
	}
	logEnabled := boolValue(p.cfg.LoggerHandlerEnabled, true) && p.cfg.Logger != nil

	for i, msg := range msgs {
		prepared, err := p.prepareSyncMessage(msg)
		if err != nil {
			results[i].Err = err
			continue
		}
		preparedStorage[i] = prepared
		msgPtr := &preparedStorage[i]
		pending = append(pending, batchPendingItem{
			origIdx: i,
			msg:     msgPtr,
			state:   primretry.NewAttemptState(retryCfg),
		})
		pendingMsgs = append(pendingMsgs, msgPtr)
	}

	for attempt := 1; len(pending) > 0; attempt++ {
		if err := ctx.Err(); err != nil {
			for _, item := range pending {
				results[item.origIdx].Err = err
				if logEnabled {
					p.logBatchOutcome(ctx, item.msg, nil, err, attempt, time.Since(start))
				}
			}
			return results
		}

		batchOut, batchErr := p.sender.SendBatchReport(ctx, pendingMsgs)

		nextPending := pending[:0]
		nextMsgs := pendingMsgs[:0]
		wait := primretry.Backoff(retryCfg, attempt)

		for idx, item := range pending {
			var itemRes *produce.Result
			var itemErr error
			if batchErr != nil {
				itemErr = batchErr
			} else {
				itemRes = batchOut[idx].Result
				itemErr = batchOut[idx].Err
			}

			if itemErr == nil {
				if itemRes != nil && itemRes.Attempt == 0 {
					itemRes.Attempt = attempt
				}
				results[item.origIdx].Result = itemRes
				if logEnabled {
					p.logBatchOutcome(ctx, item.msg, itemRes, nil, attempt, time.Since(start))
				}
				continue
			}

			exhausted, firstExhausted := item.state.Check(attempt)
			willRetry := !exhausted || policy == ProducerExhaustedPolicyBlock
			p.emitBatchFailure(
				ctx,
				item.msg,
				itemErr,
				attempt,
				ProducerFailureStageRetry,
				policy,
				willRetry,
			)
			if firstExhausted {
				p.emitBatchFailure(
					ctx,
					item.msg,
					itemErr,
					attempt,
					ProducerFailureStageExhausted,
					policy,
					policy == ProducerExhaustedPolicyBlock,
				)
			}

			if exhausted {
				switch policy {
				case ProducerExhaustedPolicyStop:
					stopErr := fmt.Errorf("produce message exhausted retries: %w", itemErr)
					p.emitBatchFailure(
						ctx,
						item.msg,
						stopErr,
						attempt,
						ProducerFailureStageStop,
						policy,
						false,
					)
					p.logBatchRetry(
						ctx,
						slog.LevelError,
						"xkafka producer stop",
						item.msg,
						stopErr,
						attempt,
						0,
					)
					results[item.origIdx].Err = stopErr
					if logEnabled {
						p.logBatchOutcome(ctx, item.msg, nil, stopErr, attempt, time.Since(start))
					}
					continue
				case ProducerExhaustedPolicyDrop:
					dropErr := fmt.Errorf("%w: %v", ErrProducerDropped, itemErr)
					p.emitBatchFailure(
						ctx,
						item.msg,
						dropErr,
						attempt,
						ProducerFailureStageDrop,
						policy,
						false,
					)
					p.logBatchRetry(
						ctx,
						slog.LevelError,
						"xkafka producer drop",
						item.msg,
						dropErr,
						attempt,
						0,
					)
					results[item.origIdx].Err = dropErr
					if logEnabled {
						p.logBatchOutcome(ctx, item.msg, nil, dropErr, attempt, time.Since(start))
					}
					continue
				case ProducerExhaustedPolicyBlock:
				}
			}

			p.logBatchRetry(
				ctx,
				slog.LevelWarn,
				"xkafka producer retrying",
				item.msg,
				itemErr,
				attempt,
				wait,
			)
			nextPending = append(nextPending, item)
			nextMsgs = append(nextMsgs, item.msg)
		}

		pending = nextPending
		pendingMsgs = nextMsgs
		if len(pending) == 0 {
			break
		}

		if waitErr := backoff.Wait(ctx, wait); waitErr != nil {
			for _, item := range pending {
				results[item.origIdx].Err = waitErr
				if logEnabled {
					p.logBatchOutcome(ctx, item.msg, nil, waitErr, attempt, time.Since(start))
				}
			}
			return results
		}
	}

	return results
}

func (p *Producer) emitBatchFailure(
	ctx context.Context,
	msg *produce.Message,
	err error,
	attempt int,
	stage ProducerFailureStage,
	policy ProducerExhaustedPolicy,
	willRetry bool,
) {
	if p.cfg.FailureHook == nil {
		return
	}
	p.cfg.FailureHook(ctx, ProducerFailureEvent{
		Message:   msg,
		Attempt:   attempt,
		Err:       err,
		Stage:     stage,
		Policy:    policy,
		WillRetry: willRetry,
		Timestamp: time.Now(),
	})
}

func (p *Producer) logBatchRetry(
	ctx context.Context,
	level slog.Level,
	text string,
	msg *produce.Message,
	err error,
	attempt int,
	wait time.Duration,
) {
	if p.cfg.Logger == nil || !p.cfg.Logger.Enabled(ctx, level) {
		return
	}
	var attrs [7]slog.Attr
	attrs[0] = slog.Int("attempt", attempt)
	attrs[1] = slog.String("dispatch_key", router.ProduceDispatchKey(msg))
	attrs[2] = slog.Int("worker", 0)
	attrs[3] = slog.String("topic", msg.Topic)
	attrs[4] = slog.String("key", string(msg.Key))
	n := 5
	if wait > 0 {
		attrs[n] = slog.Duration("backoff", wait)
		n++
	}
	if err != nil {
		attrs[n] = slog.String("error", err.Error())
		n++
	}
	p.cfg.Logger.LogAttrs(ctx, level, text, attrs[:n]...)
}

func (p *Producer) logBatchOutcome(
	ctx context.Context,
	msg *produce.Message,
	res *produce.Result,
	err error,
	attempt int,
	duration time.Duration,
) {
	level := slog.LevelInfo
	if err != nil {
		level = slog.LevelError
	}
	if !p.cfg.Logger.Enabled(ctx, level) {
		return
	}
	var attrs [10]slog.Attr
	attrs[0] = slog.Duration("duration", duration)
	attrs[1] = slog.Int("attempt", attempt)
	attrs[2] = slog.String("dispatch_key", router.ProduceDispatchKey(msg))
	attrs[3] = slog.Int("worker", 0)
	attrs[4] = slog.String("topic", msg.Topic)
	attrs[5] = slog.String("key", string(msg.Key))
	n := 6
	if res != nil {
		attrs[n] = slog.Int64("partition", int64(res.Partition))
		attrs[n+1] = slog.Int64("offset", res.Offset)
		n += 2
	}
	if err != nil {
		attrs[n] = slog.String("result", "error")
		attrs[n+1] = slog.String("error", err.Error())
		p.cfg.Logger.LogAttrs(ctx, slog.LevelError, "xkafka produce failed", attrs[:n+2]...)
		return
	}
	attrs[n] = slog.String("result", "success")
	p.cfg.Logger.LogAttrs(ctx, slog.LevelInfo, "xkafka produce success", attrs[:n+1]...)
}

func (p *Producer) buildProduceChain(
	topic string,
	business produce.HandlerFunc,
) produce.HandlerFunc {
	return produce.Compose(p.handlersForTopic(topic), business)
}

func (p *Producer) handlersForTopic(topic string) []produce.Handler {
	selected := p.cfg.GlobalHandlers
	if topicCfg, ok := p.cfg.TopicHandlers[topic]; ok {
		selected = selectTopicHandlers(selected, topicCfg.Mode, topicCfg.Handlers)
	}

	capacity := len(selected) + 1
	if boolValue(p.cfg.LoggerHandlerEnabled, true) {
		capacity++
	}
	handlers := make([]produce.Handler, 0, capacity)
	if boolValue(p.cfg.LoggerHandlerEnabled, true) {
		handlers = append(handlers, plogger.New(p.cfg.Logger))
	}
	handlers = append(handlers, pretry.New(
		p.cfg.RetryConfig,
		p.cfg.ExhaustedPolicy,
		p.cfg.FailureHook,
		p.cfg.Logger,
	))
	return append(handlers, selected...)
}

func (p *Producer) send(
	ctx context.Context,
	msgCtx *produce.MessageContext,
) (*produce.Result, error) {
	if msgCtx == nil {
		return nil, ErrNilProducerMessage
	}
	return p.sender.Send(ctx, msgCtx.Message)
}

func toRuntimeDispatchMode(mode ProducerDispatchMode) rtproducer.DispatchMode {
	switch mode {
	case ProducerDispatchModeSerial:
		return rtproducer.DispatchModeSerial
	case ProducerDispatchModeParallel:
		return rtproducer.DispatchModeParallel
	default:
		return rtproducer.DispatchModeKeySharded
	}
}

func cloneProducerMessage(msg *produce.Message) *produce.Message {
	if msg == nil {
		return nil
	}

	cloned := *msg
	if len(msg.Key) > 0 {
		cloned.Key = append([]byte(nil), msg.Key...)
	}
	if len(msg.Value) > 0 {
		cloned.Value = append([]byte(nil), msg.Value...)
	}
	if len(msg.Headers) > 0 {
		cloned.Headers = make([]sarama.RecordHeader, len(msg.Headers))
		for i, header := range msg.Headers {
			var item sarama.RecordHeader
			if len(header.Key) > 0 {
				item.Key = append([]byte(nil), header.Key...)
			}
			if len(header.Value) > 0 {
				item.Value = append([]byte(nil), header.Value...)
			}
			cloned.Headers[i] = item
		}
	}
	return &cloned
}
