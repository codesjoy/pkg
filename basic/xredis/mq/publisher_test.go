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
	"hash/fnv"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestPublishUsesDefaultAndOverrideStream(t *testing.T) {
	t.Parallel()

	client := newTestClient(t)
	publisher, err := NewPublisher(client, PublisherConfig{DefaultStream: "jobs"})
	require.NoError(t, err)

	first, err := publisher.Publish(context.Background(), &Message{
		Payload: []byte("one"),
		Headers: map[string]string{"kind": "email"},
	})
	require.NoError(t, err)
	require.Equal(t, "jobs", first.BaseStream)
	require.Equal(t, "jobs", first.Stream)
	require.Equal(t, 0, first.Shard)

	second, err := publisher.Publish(context.Background(), &Message{
		Stream:  "jobs:priority",
		Payload: []byte("two"),
	})
	require.NoError(t, err)
	require.Equal(t, "jobs:priority", second.BaseStream)
	require.Equal(t, "jobs:priority", second.Stream)
	require.Equal(t, 0, second.Shard)

	raw, err := client.XRange(context.Background(), "jobs", "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, raw, 1)
	require.Equal(t, "one", raw[0].Values[defaultPayloadField])
	require.Equal(t, "email", raw[0].Values[defaultHeaderPrefix+"kind"])

	override, err := client.XRange(context.Background(), "jobs:priority", "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, override, 1)
	require.Equal(t, "two", override[0].Values[defaultPayloadField])
}

func TestPublishOrderedShardRouting(t *testing.T) {
	t.Parallel()

	client := newTestClient(t)
	publisher, err := NewPublisher(client, PublisherConfig{
		DefaultStream:     "jobs",
		OrderedShardCount: 4,
	})
	require.NoError(t, err)

	result, err := publisher.Publish(context.Background(), &Message{
		Payload: []byte("one"),
		Headers: map[string]string{defaultOrderKeyHeader: "order-1"},
	})
	require.NoError(t, err)

	expectedShard := shardForKey("order-1", 4)
	expectedStream := shardStreamName("jobs", "", expectedShard)
	require.Equal(t, "jobs", result.BaseStream)
	require.Equal(t, expectedStream, result.Stream)
	require.Equal(t, expectedShard, result.Shard)

	raw, err := client.XRange(context.Background(), expectedStream, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, raw, 1)
	require.Equal(t, "one", raw[0].Values[defaultPayloadField])
}

func TestPublishOrderedShardFallbackToBaseStreamKey(t *testing.T) {
	t.Parallel()

	client := newTestClient(t)
	publisher, err := NewPublisher(client, PublisherConfig{
		DefaultStream:     "jobs",
		OrderedShardCount: 4,
	})
	require.NoError(t, err)

	result, err := publisher.Publish(context.Background(), &Message{Payload: []byte("one")})
	require.NoError(t, err)

	expectedShard := shardForKey("jobs", 4)
	require.Equal(t, expectedShard, result.Shard)
	require.Equal(t, shardStreamName("jobs", "", expectedShard), result.Stream)
}

func TestPublishBatchFailsFast(t *testing.T) {
	t.Parallel()

	client := newTestClient(t)
	publisher, err := NewPublisher(client, PublisherConfig{DefaultStream: "jobs"})
	require.NoError(t, err)

	results, err := publisher.PublishBatch(
		context.Background(),
		&Message{Payload: []byte("one")},
		nil,
		&Message{Payload: []byte("three")},
	)
	require.Error(t, err)
	require.Len(t, results, 3)
	require.NotNil(t, results[0])
	require.Nil(t, results[1])
	require.Nil(t, results[2])
	require.Contains(t, err.Error(), "publish batch index 1")
}

func TestPublishRequiresStreamWithoutDefault(t *testing.T) {
	t.Parallel()

	client := newTestClient(t)
	publisher, err := NewPublisher(client, PublisherConfig{})
	require.NoError(t, err)

	_, err = publisher.Publish(context.Background(), &Message{Payload: []byte("one")})
	require.ErrorIs(t, err, ErrMessageStreamRequired)
}

func TestPublishBatchPipelinedSingleRoundTrip(t *testing.T) {
	t.Parallel()

	client := newTestClient(t)
	var singleCalls, pipelineCalls atomic.Int32
	client.AddHook(&batchMonitorHook{
		singleCalls:   &singleCalls,
		pipelineCalls: &pipelineCalls,
	})

	publisher, err := NewPublisher(client, PublisherConfig{
		DefaultStream:     "jobs",
		OrderedShardCount: 4,
	})
	require.NoError(t, err)

	results, err := publisher.PublishBatch(
		context.Background(),
		&Message{Payload: []byte("m1"), Headers: map[string]string{"x-order-key": "u1"}},
		&Message{Payload: []byte("m2"), Headers: map[string]string{"x-order-key": "u2"}},
		&Message{Payload: []byte("m3"), Headers: map[string]string{"x-order-key": "u1"}},
	)
	require.NoError(t, err)
	require.Len(t, results, 3)
	require.Zero(t, singleCalls.Load())
	require.Equal(t, int32(1), pipelineCalls.Load())
}

func TestShardForKeyMatchesStdlibFNV1a(t *testing.T) {
	t.Parallel()

	keys := []string{"", "jobs", "user-42", "order-1", "parallel-a", "中文键-99"}
	for _, key := range keys {
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		want := int(h.Sum32() % 8)
		require.Equal(t, want, shardForKey(key, 8), "key=%q", key)
	}
}

func BenchmarkShardForKey(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = shardForKey("order-user-4294967295", 16)
	}
}

func BenchmarkPublish(b *testing.B) {
	mr := miniredis.RunT(b)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() {
		_ = client.Close()
	})

	publisher, err := NewPublisher(client, PublisherConfig{
		DefaultStream:     "jobs",
		OrderedShardCount: 8,
	})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	msg := &Message{
		Payload: []byte("benchmark-payload-body-content"),
		Headers: map[string]string{
			"kind":        "welcome",
			"x-order-key": "user-42",
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, pubErr := publisher.Publish(ctx, msg); pubErr != nil {
			b.Fatal(pubErr)
		}
	}
}

func BenchmarkPublishBatch32(b *testing.B) {
	mr := miniredis.RunT(b)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() {
		_ = client.Close()
	})

	publisher, err := NewPublisher(client, PublisherConfig{
		DefaultStream:     "jobs",
		OrderedShardCount: 8,
	})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	batch := make([]*Message, 32)
	for i := range batch {
		batch[i] = &Message{
			Payload: []byte("benchmark-payload-body-content"),
			Headers: map[string]string{
				"kind":        "welcome",
				"x-order-key": "user-42",
			},
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, pubErr := publisher.PublishBatch(ctx, batch...); pubErr != nil {
			b.Fatal(pubErr)
		}
	}
}

type batchMonitorHook struct {
	singleCalls   *atomic.Int32
	pipelineCalls *atomic.Int32
}

func (h *batchMonitorHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *batchMonitorHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd != nil && cmd.Name() == "xadd" {
			h.singleCalls.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *batchMonitorHook) ProcessPipelineHook(
	next redis.ProcessPipelineHook,
) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if cmd != nil && cmd.Name() == "xadd" {
				h.pipelineCalls.Add(1)
				break
			}
		}
		return next(ctx, cmds)
	}
}

func newTestClient(t *testing.T) redis.UniversalClient {
	t.Helper()

	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		require.NoError(t, client.Close())
	})
	return client
}
