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

package router

import (
	"fmt"
	"hash/fnv"
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

func TestDefaultConsumeKeyExtractor(t *testing.T) {
	t.Parallel()

	_, err := DefaultConsumeKeyExtractor(nil)
	require.Error(t, err)

	key, err := DefaultConsumeKeyExtractor(&sarama.ConsumerMessage{
		Topic:     "orders",
		Partition: 2,
		Key:       []byte("order-1"),
	})
	require.NoError(t, err)
	require.Equal(t, "order-1", key)

	key, err = DefaultConsumeKeyExtractor(&sarama.ConsumerMessage{
		Topic:     "orders",
		Partition: 2,
	})
	require.NoError(t, err)
	require.Equal(t, "orders:2", key)
}

func TestExtractConsumeKeyWithPrecomputedFallback(t *testing.T) {
	t.Parallel()

	msg := &sarama.ConsumerMessage{Topic: "orders", Partition: 7}
	key, err := ExtractConsumeKey(nil, msg, "orders:7")
	require.NoError(t, err)
	require.Equal(t, "orders:7", key)

	key, err = ExtractConsumeKey(func(*sarama.ConsumerMessage) (string, error) {
		return "", nil
	}, msg, "orders:7")
	require.NoError(t, err)
	require.Equal(t, "orders:7", key)
}

func TestFormatPartitionKey(t *testing.T) {
	t.Parallel()

	require.Equal(t, "orders:0", FormatPartitionKey("orders", 0))
	require.Equal(t, "orders:128", FormatPartitionKey("orders", 128))
	longTopic := "very.long.kafka.topic.name.exceeding.sixty.four.bytes.stack.buffer.threshold"
	require.Equal(
		t,
		fmt.Sprintf("%s:%d", longTopic, 42),
		FormatPartitionKey(longTopic, 42),
	)
}

func TestShardForKeyMatchesStdFNV32a(t *testing.T) {
	t.Parallel()

	keys := []string{
		"",
		"a",
		"same-key",
		"order-1234567890",
		"orders:0",
		"unicode-订单-key-99",
	}
	shardCounts := []int{1, 4, 16, 32, 64, 127}

	for _, shardCount := range shardCounts {
		for _, k := range keys {
			h := fnv.New32a()
			_, _ = h.Write([]byte(k))
			want := int(h.Sum32() % uint32(shardCount))
			if shardCount == 1 {
				want = 0
			}

			require.Equal(t, want, ShardForKey(k, shardCount))
			require.Equal(t, want, ShardForBytes([]byte(k), shardCount))
		}
	}
}

func TestShardForKeyStable(t *testing.T) {
	t.Parallel()

	first := ShardForKey("same-key", 32)
	for i := 0; i < 100; i++ {
		require.Equal(t, first, ShardForKey("same-key", 32))
	}
}

func TestProduceDispatchKey(t *testing.T) {
	t.Parallel()

	require.Equal(t, "", ProduceDispatchKey(nil))
	require.Equal(t, "k", ProduceDispatchKey(&produce.Message{Topic: "orders", Key: []byte("k")}))
	require.Equal(t, "orders", ProduceDispatchKey(&produce.Message{Topic: "orders"}))
}

func BenchmarkShardForKey(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = ShardForKey("order-987654321", 32)
	}
}

func BenchmarkShardForBytes(b *testing.B) {
	key := []byte("order-987654321")
	b.ReportAllocs()
	for b.Loop() {
		_ = ShardForBytes(key, 32)
	}
}
