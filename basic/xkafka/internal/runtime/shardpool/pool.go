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

// Package shardpool provides a bounded, key-sharded worker pool shared by
// group and partition consumer runtimes.
package shardpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// HandlerFunc processes one item in a shard worker.
type HandlerFunc[T any] func(ctx context.Context, item T) error

// Pool manages sharded FIFO worker queues with lock-free fatal error capture
// and distinct graceful-drain vs immediate-abort shutdown modes.
type Pool[T any] struct {
	ctx    context.Context
	cancel context.CancelFunc

	handle HandlerFunc[T]
	shards []chan T
	wg     sync.WaitGroup

	fatalErr atomic.Pointer[error]

	closeQueuesOnce sync.Once
	shutdownOnce    sync.Once
}

// New creates and starts a sharded worker pool bound to parentCtx.
func New[T any](
	parentCtx context.Context,
	shardCount int,
	queueSize int,
	handle HandlerFunc[T],
) *Pool[T] {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if shardCount <= 0 {
		shardCount = 1
	}
	if queueSize <= 0 {
		queueSize = 1
	}

	// #nosec G118 -- cancel is stored on Pool and invoked by Abort, Drain, and Shutdown.
	ctx, cancel := context.WithCancel(parentCtx)
	p := &Pool[T]{
		ctx:    ctx,
		cancel: cancel,
		handle: handle,
		shards: make([]chan T, shardCount),
	}

	for i := 0; i < shardCount; i++ {
		queue := make(chan T, queueSize)
		p.shards[i] = queue
		p.wg.Add(1)
		go p.runWorker(queue)
	}

	return p
}

// Context returns the pool's lifecycle context.
func (p *Pool[T]) Context() context.Context {
	return p.ctx
}

// ShardCount returns the number of shard queues in the pool.
func (p *Pool[T]) ShardCount() int {
	return len(p.shards)
}

// Enqueue routes item into the target shard queue or unblocks on pool cancellation.
// Callers must stop calling Enqueue before invoking Drain or Shutdown.
func (p *Pool[T]) Enqueue(shard int, item T) error {
	if shard < 0 || shard >= len(p.shards) {
		return fmt.Errorf("invalid shard index %d with shard count %d", shard, len(p.shards))
	}

	select {
	case <-p.ctx.Done():
		return p.ctx.Err()
	default:
	}

	select {
	case <-p.ctx.Done():
		return p.ctx.Err()
	case p.shards[shard] <- item:
		return nil
	}
}

// Abort records the first non-nil fatal error and immediately cancels the pool
// context without closing shard channels (safe while producers are still active).
func (p *Pool[T]) Abort(err error) {
	if err != nil {
		boxed := err
		p.fatalErr.CompareAndSwap(nil, &boxed)
	}
	p.cancel()
}

// FatalErr returns the first fatal error recorded on the pool, if any.
func (p *Pool[T]) FatalErr() error {
	ptr := p.fatalErr.Load()
	if ptr == nil {
		return nil
	}
	return *ptr
}

// ErrorOr returns FatalErr if present, otherwise fallback.
func (p *Pool[T]) ErrorOr(fallback error) error {
	if err := p.FatalErr(); err != nil {
		return err
	}
	return fallback
}

// Drain closes all shard queues (after all Enqueue callers have finished) and
// waits for workers to finish processing buffered items while parentCtx remains active.
func (p *Pool[T]) Drain() {
	p.shutdownOnce.Do(func() {
		p.closeQueues()
		p.wg.Wait()
		p.cancel()
	})
}

// Shutdown cancels the pool context immediately, closes all shard queues, and
// waits for all worker goroutines to exit.
func (p *Pool[T]) Shutdown() {
	p.shutdownOnce.Do(func() {
		p.cancel()
		p.closeQueues()
		p.wg.Wait()
	})
}

func (p *Pool[T]) closeQueues() {
	p.closeQueuesOnce.Do(func() {
		for _, queue := range p.shards {
			close(queue)
		}
	})
}

func (p *Pool[T]) runWorker(queue <-chan T) {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		default:
		}

		select {
		case <-p.ctx.Done():
			return
		case item, ok := <-queue:
			if !ok {
				return
			}
			if p.handle == nil {
				continue
			}
			if err := p.handle(p.ctx, item); err != nil {
				if errors.Is(err, context.Canceled) && p.ctx.Err() != nil {
					return
				}
				p.Abort(err)
				return
			}
		}
	}
}
