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

package mq

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/codesjoy/pkg/basic/xredis/internal/xutil"
)

// Consumer wraps one Redis Streams consumer group loop.
type Consumer struct {
	client redis.UniversalClient
	cfg    ConsumerConfig

	mu        sync.Mutex
	active    bool
	closed    bool
	closedCh  chan struct{}
	closeOnce sync.Once
}

// NewConsumer creates a configured consumer wrapper.
func NewConsumer(client redis.UniversalClient, cfg ConsumerConfig) (*Consumer, error) {
	if xutil.IsNil(client) {
		return nil, ErrNilClient
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &Consumer{
		client:   client,
		cfg:      cfg,
		closedCh: make(chan struct{}),
	}, nil
}

// Consume starts consuming until ctx is done, Close is called, or handler returns an error.
func (c *Consumer) Consume(ctx context.Context, handler HandlerFunc) error {
	if c == nil {
		return ErrNilConsumer
	}
	if handler == nil {
		return ErrNilHandlerFunc
	}

	ctx = normalizeContext(ctx)
	bindings := consumerBindings(c.cfg)
	bindingIndex := bindingByStream(bindings)
	readStreams := readGroupStreams(bindings)

	// Mark the consumer as active; prevents concurrent Consume calls.
	if err := c.activate(); err != nil {
		return err
	}
	defer c.deactivate()

	// Derive a unified read context canceled on Close() or fatal worker error.
	readCtx, cancelRead := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() {
		select {
		case <-c.closedCh:
			cancelRead()
		case <-readCtx.Done():
		case <-watchDone:
		}
	}()
	defer func() {
		close(watchDone)
		cancelRead()
	}()

	// Auto-create the consumer group on each shard stream if configured.
	if c.cfg.AutoCreateGroup {
		if err := c.ensureGroups(readCtx, bindings); err != nil {
			return c.resolveLoopErr(ctx, nil, err)
		}
	}

	// Create the shard-queue runtime only when concurrency > 1.
	runtime := c.newRuntime(ctx, readCtx, cancelRead, handler)
	if runtime != nil {
		defer runtime.shutdown()
	}

	claimSt := newClaimState(len(bindings), c.cfg.AutoClaimMinIdle)

	// Main consume loop: reclaim idle pending messages when due, then read new deliveries.
	for {
		select {
		case <-ctx.Done():
			return c.finishConsume(runtime, ctx.Err())
		case <-c.closedCh:
			return c.finishConsume(runtime, ErrConsumerClosed)
		case <-readCtx.Done():
			return c.finishConsume(runtime, c.resolveLoopErr(ctx, runtime, readCtx.Err()))
		default:
		}

		if claimSt.shouldClaim(time.Now()) {
			claimed, err := c.claimPending(readCtx, bindings, &claimSt)
			if err != nil {
				return c.finishConsume(runtime, c.resolveLoopErr(ctx, runtime, err))
			}
			if len(claimed) > 0 {
				err = c.handleMessages(ctx, readCtx, handler, claimed, true, runtime)
				if err != nil {
					return c.finishConsume(runtime, c.resolveLoopErr(ctx, runtime, err))
				}
				continue
			}
		}

		deliveries, err := c.readDeliveries(readCtx, readStreams, bindingIndex)
		if err != nil {
			return c.finishConsume(runtime, c.resolveLoopErr(ctx, runtime, err))
		}
		if len(deliveries) == 0 {
			// Stream was idle; allow the next iteration to check pending entries immediately.
			claimSt.resetTimer()
			continue
		}
		if err := c.handleMessages(ctx, readCtx, handler, deliveries, false, runtime); err != nil {
			return c.finishConsume(runtime, c.resolveLoopErr(ctx, runtime, err))
		}
	}
}

// finishConsume ensures shard workers drain/stop cleanly and surfaces any fatal
// worker error ahead of a cancellation sentinel.
func (c *Consumer) finishConsume(runtime *consumeRuntime, loopErr error) error {
	if runtime != nil {
		runtime.shutdown()
		if fatalErr := runtime.fatal(); fatalErr != nil {
			return fatalErr
		}
	}
	return loopErr
}

// Close marks the consumer as closed and stops future Consume calls.
func (c *Consumer) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		close(c.closedCh)
		c.mu.Unlock()
	})
	return nil
}

// isClosed returns whether the consumer has been closed.
func (c *Consumer) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// orderedMode returns true when the consumer is using ordered shard ownership.
func (c *Consumer) orderedMode() bool {
	return len(c.cfg.OwnedShards) > 0
}

// runtimeQueueIDs returns the shard IDs that should back runtime queues.
func (c *Consumer) runtimeQueueIDs() []int {
	if c.orderedMode() {
		return append([]int(nil), c.cfg.OwnedShards...)
	}
	queueIDs := make([]int, c.cfg.ShardCount)
	for shard := range queueIDs {
		queueIDs[shard] = shard
	}
	return queueIDs
}

// ensureGroups creates consumer groups on each shard stream, tolerating
// the BUSYGROUP error that indicates the group already exists.
func (c *Consumer) ensureGroups(ctx context.Context, bindings []streamBinding) error {
	if len(bindings) == 1 {
		err := c.client.XGroupCreateMkStream(
			ctx,
			bindings[0].ShardStream,
			c.cfg.Group,
			c.cfg.GroupStartID,
		).Err()
		if err != nil && !isBusyGroupError(err) {
			return err
		}
		return nil
	}

	cmds := make([]*redis.StatusCmd, len(bindings))
	_, _ = c.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for idx, binding := range bindings {
			cmds[idx] = pipe.XGroupCreateMkStream(
				ctx,
				binding.ShardStream,
				c.cfg.Group,
				c.cfg.GroupStartID,
			)
		}
		return nil
	})
	for _, cmd := range cmds {
		if err := cmd.Err(); err != nil && !isBusyGroupError(err) {
			return err
		}
	}
	return nil
}

// activate marks the consumer as active; returns an error if closed or already active.
func (c *Consumer) activate() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return ErrConsumerClosed
	}
	if c.active {
		return ErrConsumerActive
	}

	c.active = true
	return nil
}

// deactivate clears the active flag when Consume returns.
func (c *Consumer) deactivate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active = false
}

// newRuntime creates a consumeRuntime only when multiple shard queues are used.
func (c *Consumer) newRuntime(
	callCtx context.Context,
	readCtx context.Context,
	cancelRead context.CancelFunc,
	handler HandlerFunc,
) *consumeRuntime {
	queueIDs := c.runtimeQueueIDs()
	if len(queueIDs) <= 1 {
		return nil
	}
	return newConsumeRuntime(
		callCtx,
		readCtx,
		cancelRead,
		c.client,
		queueIDs,
		c.cfg.ShardQueueSize,
		handler,
	)
}

// resolveLoopErr maps internal readCtx cancellation back to fatal worker errors,
// caller context cancellation, or ErrConsumerClosed.
func (c *Consumer) resolveLoopErr(
	callCtx context.Context,
	runtime *consumeRuntime,
	err error,
) error {
	if runtime != nil {
		if fatalErr := runtime.fatal(); fatalErr != nil {
			return fatalErr
		}
	}
	if callCtx.Err() != nil && errors.Is(err, context.Canceled) {
		return callCtx.Err()
	}
	if c.isClosed() && errors.Is(err, context.Canceled) {
		return ErrConsumerClosed
	}
	return err
}

// claimState tracks per-binding XAUTOCLAIM cursors and adaptive polling cadence.
type claimState struct {
	cursors     []string
	nextClaimAt time.Time
	interval    time.Duration
}

func newClaimState(bindingCount int, minIdle time.Duration) claimState {
	cursors := make([]string, bindingCount)
	for i := range cursors {
		cursors[i] = "0-0"
	}

	interval := minIdle / 2
	if interval > time.Second {
		interval = time.Second
	}
	if interval < 5*time.Millisecond {
		interval = 5 * time.Millisecond
	}

	return claimState{
		cursors:  cursors,
		interval: interval,
	}
}

func (s *claimState) shouldClaim(now time.Time) bool {
	return s.nextClaimAt.IsZero() || !now.Before(s.nextClaimAt)
}

func (s *claimState) resetTimer() {
	s.nextClaimAt = time.Time{}
}

// queuedDelivery pairs a raw Redis message with its stream binding.
type queuedDelivery struct {
	binding streamBinding
	raw     redis.XMessage
}

// claimPending uses XAUTOCLAIM (pipelined across shards when len > 1) to take
// over idle messages across all bindings.
func (c *Consumer) claimPending(
	readCtx context.Context,
	bindings []streamBinding,
	state *claimState,
) ([]queuedDelivery, error) {
	if len(bindings) == 1 {
		msgs, nextStart, err := c.client.XAutoClaim(readCtx, &redis.XAutoClaimArgs{
			Stream:   bindings[0].ShardStream,
			Group:    c.cfg.Group,
			Consumer: c.cfg.Consumer,
			MinIdle:  c.cfg.AutoClaimMinIdle,
			Start:    state.cursors[0],
			Count:    c.cfg.AutoClaimCount,
		}).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		if len(msgs) == 0 || nextStart == "" {
			state.cursors[0] = "0-0"
			state.nextClaimAt = time.Now().Add(state.interval)
			return nil, nil
		}

		state.cursors[0] = nextStart
		state.resetTimer()
		deliveries := make([]queuedDelivery, len(msgs))
		for idx, msg := range msgs {
			deliveries[idx] = queuedDelivery{binding: bindings[0], raw: msg}
		}
		return deliveries, nil
	}

	cmds := make([]*redis.XAutoClaimCmd, len(bindings))
	_, _ = c.client.Pipelined(readCtx, func(pipe redis.Pipeliner) error {
		for idx, binding := range bindings {
			cmds[idx] = pipe.XAutoClaim(readCtx, &redis.XAutoClaimArgs{
				Stream:   binding.ShardStream,
				Group:    c.cfg.Group,
				Consumer: c.cfg.Consumer,
				MinIdle:  c.cfg.AutoClaimMinIdle,
				Start:    state.cursors[idx],
				Count:    c.cfg.AutoClaimCount,
			})
		}
		return nil
	})

	var deliveries []queuedDelivery
	for idx, cmd := range cmds {
		msgs, nextStart, err := cmd.Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				state.cursors[idx] = "0-0"
				continue
			}
			return nil, err
		}
		if len(msgs) == 0 || nextStart == "" {
			state.cursors[idx] = "0-0"
			continue
		}
		state.cursors[idx] = nextStart
		for _, msg := range msgs {
			deliveries = append(deliveries, queuedDelivery{binding: bindings[idx], raw: msg})
		}
	}

	if len(deliveries) == 0 {
		state.nextClaimAt = time.Now().Add(state.interval)
	} else {
		state.resetTimer()
	}
	return deliveries, nil
}

// readDeliveries reads new messages via XREADGROUP and maps them to their
// stream bindings.
func (c *Consumer) readDeliveries(
	readCtx context.Context,
	readStreams []string,
	bindingIndex map[string]streamBinding,
) ([]queuedDelivery, error) {
	readStart := time.Now()
	streams, err := c.client.XReadGroup(readCtx, &redis.XReadGroupArgs{
		Group:    c.cfg.Group,
		Consumer: c.cfg.Consumer,
		Streams:  readStreams,
		Count:    c.cfg.Count,
		Block:    c.cfg.Block,
	}).Result()
	readElapsed := time.Since(readStart)

	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, c.waitForMore(readCtx, readElapsed)
		}
		return nil, err
	}
	if len(streams) == 0 {
		return nil, c.waitForMore(readCtx, readElapsed)
	}

	totalMsgs := 0
	for _, stream := range streams {
		totalMsgs += len(stream.Messages)
	}
	if totalMsgs == 0 {
		return nil, c.waitForMore(readCtx, readElapsed)
	}

	deliveries := make([]queuedDelivery, 0, totalMsgs)
	for _, stream := range streams {
		binding, ok := bindingIndex[stream.Stream]
		if !ok {
			continue
		}
		for _, msg := range stream.Messages {
			deliveries = append(deliveries, queuedDelivery{binding: binding, raw: msg})
		}
	}
	if len(deliveries) == 0 {
		return nil, c.waitForMore(readCtx, readElapsed)
	}
	return deliveries, nil
}

// handleMessages dispatches deliveries to the handler either directly or
// through the shard-queue runtime.
func (c *Consumer) handleMessages(
	callCtx context.Context,
	readCtx context.Context,
	handler HandlerFunc,
	deliveries []queuedDelivery,
	claimed bool,
	runtime *consumeRuntime,
) error {
	var claimedCounts []int64
	if claimed {
		var err error
		claimedCounts, err = c.claimedDeliveryCounts(readCtx, deliveries)
		if err != nil {
			return err
		}
	}

	receivedAt := time.Now()
	for idx, delivery := range deliveries {
		deliveryCount := int64(1)
		if claimed {
			deliveryCount = claimedCounts[idx]
		}
		msgCtx := c.buildMessageContext(
			delivery.binding,
			delivery.raw,
			claimed,
			deliveryCount,
			receivedAt,
		)
		if runtime == nil {
			if err := handler(callCtx, msgCtx); err != nil {
				return err
			}
			if err := c.ackDelivery(callCtx, delivery); err != nil {
				return err
			}
			continue
		}
		if err := runtime.enqueue(msgCtx); err != nil {
			return err
		}
	}
	return nil
}

// buildMessageContext constructs a MessageContext without issuing per-message RPCs.
func (c *Consumer) buildMessageContext(
	binding streamBinding,
	raw redis.XMessage,
	claimed bool,
	deliveryCount int64,
	receivedAt time.Time,
) *MessageContext {
	message := decodeMessage(binding.BaseStream, c.cfg.HeaderPrefix, c.cfg.PayloadField, raw)
	logicalKey := c.logicalKey(message, binding.BaseStream)
	shard := binding.Shard
	if !c.orderedMode() {
		shard = shardForKey(logicalKey, c.cfg.ShardCount)
	}

	return &MessageContext{
		Message:       message,
		BaseStream:    binding.BaseStream,
		ShardStream:   binding.ShardStream,
		Stream:        binding.BaseStream,
		ID:            raw.ID,
		Group:         c.cfg.Group,
		Consumer:      c.cfg.Consumer,
		LogicalKey:    logicalKey,
		Shard:         shard,
		DeliveryCount: deliveryCount,
		Claimed:       claimed,
		ReceivedAt:    receivedAt,
	}
}

// logicalKey resolves the ordering key for a message.
func (c *Consumer) logicalKey(message *Message, fallback string) string {
	return resolveLogicalKey(messageHeaders(message), c.cfg.OrderKeyHeader, fallback)
}

// ackDelivery sends XACK for a single delivery.
func (c *Consumer) ackDelivery(ctx context.Context, delivery queuedDelivery) error {
	return c.client.XAck(
		ctx,
		delivery.binding.ShardStream,
		c.cfg.Group,
		delivery.raw.ID,
	).Err()
}

// waitForMore sleeps only the remaining backoff duration beyond what XReadGroup
// already spent blocking on the server, avoiding busy-looping on non-blocking
// test servers without adding extra dead-zone latency after a real BLOCK timeout.
func (c *Consumer) waitForMore(readCtx context.Context, elapsed time.Duration) error {
	remaining := c.cfg.IdleBackoff - elapsed
	if remaining <= 0 {
		select {
		case <-readCtx.Done():
			return readCtx.Err()
		default:
			return nil
		}
	}
	return xutil.SleepContext(readCtx, remaining)
}

// claimedDeliveryCounts fetches PEL retry counts for reclaimed messages,
// pipelining XPENDING queries when multiple messages were reclaimed together.
func (c *Consumer) claimedDeliveryCounts(
	ctx context.Context,
	deliveries []queuedDelivery,
) ([]int64, error) {
	counts := make([]int64, len(deliveries))
	if len(deliveries) == 0 {
		return counts, nil
	}
	if len(deliveries) == 1 {
		count, err := c.deliveryCount(ctx, deliveries[0].binding.ShardStream, deliveries[0].raw.ID)
		if err != nil {
			return nil, err
		}
		counts[0] = count
		return counts, nil
	}

	cmds := make([]*redis.XPendingExtCmd, len(deliveries))
	_, _ = c.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for idx, delivery := range deliveries {
			cmds[idx] = pipe.XPendingExt(ctx, &redis.XPendingExtArgs{
				Stream: delivery.binding.ShardStream,
				Group:  c.cfg.Group,
				Start:  delivery.raw.ID,
				End:    delivery.raw.ID,
				Count:  1,
			})
		}
		return nil
	})

	for idx, cmd := range cmds {
		pending, err := cmd.Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			return nil, err
		}
		if len(pending) > 0 {
			counts[idx] = pending[0].RetryCount
		}
	}
	return counts, nil
}

// deliveryCount queries the pending entries list to get the retry count for
// a specific message.
func (c *Consumer) deliveryCount(ctx context.Context, stream, id string) (int64, error) {
	pending, err := c.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: stream,
		Group:  c.cfg.Group,
		Start:  id,
		End:    id,
		Count:  1,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}
	if len(pending) == 0 {
		return 0, nil
	}
	return pending[0].RetryCount, nil
}
