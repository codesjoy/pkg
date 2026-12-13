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
	"sync"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/offset"
	"github.com/codesjoy/pkg/basic/xkafka/internal/runtime/shardpool"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

type partitionID struct {
	topic     string
	partition int32
}

type queuedMessage struct {
	tracker *offset.Tracker
	msgCtx  *consume.MessageContext
}

type sessionRuntime struct {
	cfg     Config
	session sarama.ConsumerGroupSession
	pool    *shardpool.Pool[queuedMessage]

	trackerMu sync.RWMutex
	trackers  map[partitionID]*offset.Tracker

	chainMu sync.RWMutex
	chains  map[string]consume.HandlerFunc
}

func newSessionRuntime(cfg Config, session sarama.ConsumerGroupSession) *sessionRuntime {
	rt := &sessionRuntime{
		cfg:      cfg,
		session:  session,
		trackers: make(map[partitionID]*offset.Tracker),
	}
	if cfg.ChainForTopic == nil {
		rt.chains = make(map[string]consume.HandlerFunc)
	}

	rt.pool = shardpool.New(
		session.Context(),
		cfg.ShardCount,
		cfg.ShardQueueSize,
		rt.handleTask,
	)
	return rt
}

func (r *sessionRuntime) handleTask(ctx context.Context, task queuedMessage) error {
	if task.msgCtx == nil || task.msgCtx.Message == nil {
		return nil
	}

	chain := r.resolveChain(task.msgCtx.Message.Topic)
	if err := chain(ctx, task.msgCtx); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil
		}
		return err
	}

	nextOffset, advanced := task.tracker.MarkDone(task.msgCtx.Message.Offset)
	if advanced {
		r.session.MarkOffset(
			task.msgCtx.Message.Topic,
			task.msgCtx.Message.Partition,
			nextOffset,
			"",
		)
	}
	return nil
}

func (r *sessionRuntime) trackerFor(topic string, partition int32) *offset.Tracker {
	key := partitionID{topic: topic, partition: partition}

	r.trackerMu.RLock()
	tracker, ok := r.trackers[key]
	r.trackerMu.RUnlock()
	if ok {
		return tracker
	}

	r.trackerMu.Lock()
	defer r.trackerMu.Unlock()
	if tracker, ok = r.trackers[key]; ok {
		return tracker
	}
	tracker = offset.NewTracker()
	r.trackers[key] = tracker
	return tracker
}

func (r *sessionRuntime) resolveChain(topic string) consume.HandlerFunc {
	if r.cfg.ChainForTopic != nil {
		return r.cfg.ChainForTopic(topic)
	}

	r.chainMu.RLock()
	chain, ok := r.chains[topic]
	r.chainMu.RUnlock()
	if ok {
		return chain
	}

	r.chainMu.Lock()
	defer r.chainMu.Unlock()
	if chain, ok = r.chains[topic]; ok {
		return chain
	}
	chain = r.cfg.BuildChain(topic, r.cfg.Business)
	r.chains[topic] = chain
	return chain
}

func (r *sessionRuntime) abort(err error) {
	r.pool.Abort(err)
}

func (r *sessionRuntime) drain() {
	r.pool.Drain()
}

func (r *sessionRuntime) FatalErr() error {
	return r.pool.FatalErr()
}
