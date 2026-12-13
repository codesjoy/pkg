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

	"github.com/redis/go-redis/v9"
)

// consumeRuntime manages a pool of shard workers that process messages in
// parallel while preserving per-shard ordering.
type consumeRuntime struct {
	client     redis.UniversalClient
	callCtx    context.Context
	readCtx    context.Context
	cancelRead context.CancelFunc
	handler    HandlerFunc

	workers     []chan *MessageContext
	shardQueues []chan *MessageContext
	queueIndex  map[int]chan *MessageContext
	wg          sync.WaitGroup

	fatalMu  sync.RWMutex
	fatalErr error

	shutdownOnce sync.Once
}

const maxDirectShardSlot = 4096

// newConsumeRuntime creates a runtime with a buffered channel per shard and
// launches a worker goroutine for each.
func newConsumeRuntime(
	callCtx context.Context,
	readCtx context.Context,
	cancelRead context.CancelFunc,
	client redis.UniversalClient,
	queueIDs []int,
	queueSize int,
	handler HandlerFunc,
) *consumeRuntime {
	rt := &consumeRuntime{
		client:     client,
		callCtx:    callCtx,
		readCtx:    readCtx,
		cancelRead: cancelRead,
		handler:    handler,
		workers:    make([]chan *MessageContext, 0, len(queueIDs)),
	}

	maxShard := 0
	for _, shard := range queueIDs {
		if shard > maxShard {
			maxShard = shard
		}
	}
	if maxShard < maxDirectShardSlot {
		rt.shardQueues = make([]chan *MessageContext, maxShard+1)
	} else {
		rt.queueIndex = make(map[int]chan *MessageContext, len(queueIDs))
	}

	for _, shard := range queueIDs {
		queue := make(chan *MessageContext, queueSize)
		rt.workers = append(rt.workers, queue)
		if rt.shardQueues != nil {
			rt.shardQueues[shard] = queue
		} else {
			rt.queueIndex[shard] = queue
		}
		rt.wg.Add(1)
		go rt.runShardWorker(queue)
	}

	return rt
}

// lookupQueue finds the channel assigned to shard in O(1) slice access when possible.
func (r *consumeRuntime) lookupQueue(shard int) (chan *MessageContext, bool) {
	if r.shardQueues != nil {
		if shard < 0 || shard >= len(r.shardQueues) {
			return nil, false
		}
		q := r.shardQueues[shard]
		return q, q != nil
	}
	q, ok := r.queueIndex[shard]
	return q, ok
}

// enqueue dispatches a message to the shard queue corresponding to its Shard field.
func (r *consumeRuntime) enqueue(msgCtx *MessageContext) error {
	if msgCtx == nil {
		return nil
	}

	queue, ok := r.lookupQueue(msgCtx.Shard)
	if !ok {
		return ErrConsumerClosed
	}

	select {
	case <-r.readCtx.Done():
		return r.readCtx.Err()
	case queue <- msgCtx:
		return nil
	}
}

// runShardWorker processes messages from a single shard queue, calling the
// handler and ACKing on success. On handler failure, it sets a fatal error
// and cancels the shared read context.
func (r *consumeRuntime) runShardWorker(queue <-chan *MessageContext) {
	defer r.wg.Done()

	for {
		select {
		case <-r.readCtx.Done():
			return
		case msgCtx, ok := <-queue:
			if !ok {
				return
			}
			if msgCtx == nil {
				continue
			}
			if err := r.handleTask(msgCtx); err != nil {
				if errors.Is(err, context.Canceled) && r.readCtx.Err() != nil {
					return
				}
				r.setFatal(err)
				r.cancelRead()
				return
			}
		}
	}
}

// handleTask invokes the handler and ACKs the message on success.
func (r *consumeRuntime) handleTask(msgCtx *MessageContext) error {
	if err := r.handler(r.callCtx, msgCtx); err != nil {
		if errors.Is(err, context.Canceled) && r.callCtx.Err() != nil {
			return r.callCtx.Err()
		}
		return err
	}

	if err := r.client.XAck(
		r.callCtx,
		ackStream(msgCtx),
		msgCtx.Group,
		msgCtx.ID,
	).Err(); err != nil {
		if errors.Is(err, context.Canceled) && r.callCtx.Err() != nil {
			return r.callCtx.Err()
		}
		return err
	}
	return nil
}

// ackStream returns the shard stream for ACKing, falling back to the base stream.
func ackStream(msgCtx *MessageContext) string {
	if msgCtx == nil {
		return ""
	}
	if msgCtx.ShardStream != "" {
		return msgCtx.ShardStream
	}
	return msgCtx.Stream
}

// setFatal records the first fatal error that caused a worker to stop.
func (r *consumeRuntime) setFatal(err error) {
	if err == nil {
		return
	}

	r.fatalMu.Lock()
	defer r.fatalMu.Unlock()
	if r.fatalErr == nil {
		r.fatalErr = err
	}
}

// fatal returns the stored fatal error, if any.
func (r *consumeRuntime) fatal() error {
	r.fatalMu.RLock()
	defer r.fatalMu.RUnlock()
	return r.fatalErr
}

// shutdown cancels the read context, closes all shard queues, and waits
// for workers to finish.
func (r *consumeRuntime) shutdown() {
	r.shutdownOnce.Do(func() {
		r.cancelRead()
		for _, queue := range r.workers {
			close(queue)
		}
		r.wg.Wait()
	})
}
