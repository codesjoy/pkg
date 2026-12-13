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
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/codesjoy/pkg/basic/xredis/internal/xutil"
)

// Publisher wraps Redis Streams publish helpers.
type Publisher struct {
	client              redis.UniversalClient
	cfg                 PublisherConfig
	defaultShardStreams []string
}

// NewPublisher creates a configured publisher wrapper.
func NewPublisher(client redis.UniversalClient, cfg PublisherConfig) (*Publisher, error) {
	if xutil.IsNil(client) {
		return nil, ErrNilClient
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	var defaultShardStreams []string
	if cfg.DefaultStream != "" && cfg.OrderedShardCount > 0 {
		defaultShardStreams = make([]string, cfg.OrderedShardCount)
		for shard := 0; shard < cfg.OrderedShardCount; shard++ {
			defaultShardStreams[shard] = shardStreamName(
				cfg.DefaultStream,
				cfg.ShardStreamPrefix,
				shard,
			)
		}
	}

	return &Publisher{
		client:              client,
		cfg:                 cfg,
		defaultShardStreams: defaultShardStreams,
	}, nil
}

// Publish sends one message synchronously.
func (p *Publisher) Publish(ctx context.Context, msg *Message) (*PublishResult, error) {
	if p == nil {
		return nil, ErrNilPublisher
	}
	if msg == nil {
		return nil, ErrNilMessage
	}
	ctx = normalizeContext(ctx)

	// Resolve the target shard stream for this message.
	binding, err := p.resolvePublishBinding(msg)
	if err != nil {
		return nil, err
	}

	// Encode and send via XADD.
	id, err := p.client.XAdd(ctx, encodeMessage(binding.ShardStream, p.cfg, msg)).Result()
	if err != nil {
		return nil, err
	}

	return &PublishResult{
		BaseStream: binding.BaseStream,
		Stream:     binding.ShardStream,
		Shard:      binding.Shard,
		ID:         id,
		Published:  time.Now(),
	}, nil
}

// PublishBatch pre-validates messages, sends contiguous valid entries in a single
// Redis pipeline round-trip, and fails fast at the first validation or execution error.
func (p *Publisher) PublishBatch(
	ctx context.Context,
	msgs ...*Message,
) ([]*PublishResult, error) {
	if p == nil {
		return nil, ErrNilPublisher
	}
	ctx = normalizeContext(ctx)
	if len(msgs) == 0 {
		return nil, nil
	}

	results := make([]*PublishResult, len(msgs))

	type preparedMessage struct {
		binding streamBinding
		args    *redis.XAddArgs
	}
	prepared := make([]preparedMessage, 0, len(msgs))
	invalidIdx := -1
	var validationErr error

	for idx, msg := range msgs {
		if msg == nil {
			invalidIdx = idx
			validationErr = ErrNilMessage
			break
		}
		binding, err := p.resolvePublishBinding(msg)
		if err != nil {
			invalidIdx = idx
			validationErr = err
			break
		}
		prepared = append(prepared, preparedMessage{
			binding: binding,
			args:    encodeMessage(binding.ShardStream, p.cfg, msg),
		})
	}

	if len(prepared) == 1 {
		id, err := p.client.XAdd(ctx, prepared[0].args).Result()
		if err != nil {
			return results, fmt.Errorf("publish batch index 0: %w", err)
		}
		results[0] = &PublishResult{
			BaseStream: prepared[0].binding.BaseStream,
			Stream:     prepared[0].binding.ShardStream,
			Shard:      prepared[0].binding.Shard,
			ID:         id,
			Published:  time.Now(),
		}
	} else if len(prepared) > 1 {
		cmds := make([]*redis.StringCmd, len(prepared))
		_, _ = p.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
			for idx := range prepared {
				cmds[idx] = pipe.XAdd(ctx, prepared[idx].args)
			}
			return nil
		})

		publishedAt := time.Now()
		for idx, cmd := range cmds {
			id, err := cmd.Result()
			if err != nil {
				return results, fmt.Errorf("publish batch index %d: %w", idx, err)
			}
			results[idx] = &PublishResult{
				BaseStream: prepared[idx].binding.BaseStream,
				Stream:     prepared[idx].binding.ShardStream,
				Shard:      prepared[idx].binding.Shard,
				ID:         id,
				Published:  publishedAt,
			}
		}
	}

	if invalidIdx >= 0 {
		return results, fmt.Errorf("publish batch index %d: %w", invalidIdx, validationErr)
	}
	return results, nil
}

// resolvePublishBinding computes the target stream binding for msg, leveraging
// precomputed shard stream names when DefaultStream is used.
func (p *Publisher) resolvePublishBinding(msg *Message) (streamBinding, error) {
	overrideStream := trimSpaceOrEmpty(msg.Stream)
	if overrideStream == "" {
		baseStream := p.cfg.DefaultStream
		if baseStream == "" {
			return streamBinding{}, ErrMessageStreamRequired
		}
		if p.cfg.OrderedShardCount <= 0 {
			return streamBinding{
				BaseStream:  baseStream,
				ShardStream: baseStream,
				Shard:       0,
			}, nil
		}
		logicalKey := resolveLogicalKey(msg.Headers, p.cfg.OrderKeyHeader, baseStream)
		shard := shardForKey(logicalKey, p.cfg.OrderedShardCount)
		return streamBinding{
			BaseStream:  baseStream,
			ShardStream: p.defaultShardStreams[shard],
			Shard:       shard,
		}, nil
	}

	if p.cfg.OrderedShardCount <= 0 {
		return streamBinding{
			BaseStream:  overrideStream,
			ShardStream: overrideStream,
			Shard:       0,
		}, nil
	}

	logicalKey := resolveLogicalKey(msg.Headers, p.cfg.OrderKeyHeader, overrideStream)
	shard := shardForKey(logicalKey, p.cfg.OrderedShardCount)
	return streamBinding{
		BaseStream:  overrideStream,
		ShardStream: shardStreamName(overrideStream, p.cfg.ShardStreamPrefix, shard),
		Shard:       shard,
	}, nil
}
