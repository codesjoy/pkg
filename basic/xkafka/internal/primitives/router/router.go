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
	"errors"
	"strconv"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

const (
	fnvOffset32 = 2166136261
	fnvPrime32  = 16777619
)

// ErrNilConsumerMessage indicates consumer message is nil.
var ErrNilConsumerMessage = errors.New("consumer message is nil")

// ConsumeKeyExtractor derives logical key for consume shard routing.
type ConsumeKeyExtractor func(*sarama.ConsumerMessage) (string, error)

// DefaultConsumeKeyExtractor extracts message key and falls back to topic:partition.
func DefaultConsumeKeyExtractor(msg *sarama.ConsumerMessage) (string, error) {
	if msg == nil {
		return "", ErrNilConsumerMessage
	}
	if len(msg.Key) > 0 {
		return string(msg.Key), nil
	}
	return ConsumeFallbackKey(msg), nil
}

// ExtractConsumeKey resolves a logical key using an optional extractor and a
// pre-formatted fallbackKey (falling back to msg topic:partition when empty).
func ExtractConsumeKey(
	extractor ConsumeKeyExtractor,
	msg *sarama.ConsumerMessage,
	fallbackKey string,
) (string, error) {
	if extractor == nil {
		if msg == nil {
			return "", ErrNilConsumerMessage
		}
		if len(msg.Key) > 0 {
			return string(msg.Key), nil
		}
		if fallbackKey != "" {
			return fallbackKey, nil
		}
		return ConsumeFallbackKey(msg), nil
	}

	key, err := extractor(msg)
	if err != nil {
		return "", err
	}
	if key != "" {
		return key, nil
	}
	if fallbackKey != "" {
		return fallbackKey, nil
	}
	return ConsumeFallbackKey(msg), nil
}

// FormatPartitionKey formats "topic:partition" using a stack buffer without fmt reflection.
func FormatPartitionKey(topic string, partition int32) string {
	var stackBuf [64]byte
	needed := len(topic) + 1 + 11
	var buf []byte
	if needed <= len(stackBuf) {
		buf = stackBuf[:0]
	} else {
		buf = make([]byte, 0, needed)
	}
	buf = append(buf, topic...)
	buf = append(buf, ':')
	buf = strconv.AppendInt(buf, int64(partition), 10)
	return string(buf)
}

// ConsumeFallbackKey returns stable consume fallback key using topic and partition.
func ConsumeFallbackKey(msg *sarama.ConsumerMessage) string {
	if msg == nil {
		return ""
	}
	return FormatPartitionKey(msg.Topic, msg.Partition)
}

// ProduceDispatchKey picks key used by producer sharded dispatch.
func ProduceDispatchKey(msg *produce.Message) string {
	if msg == nil {
		return ""
	}
	if len(msg.Key) > 0 {
		return string(msg.Key)
	}
	return msg.Topic
}

// ShardForKey hashes key using inline FNV-1a 32-bit and maps it into [0, shardCount)
// with zero heap allocations.
func ShardForKey(key string, shardCount int) int {
	if shardCount <= 1 {
		return 0
	}
	h := uint32(fnvOffset32)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= fnvPrime32
	}
	return int(h % uint32(shardCount))
}

// ShardForBytes hashes a byte slice using inline FNV-1a 32-bit and maps it into
// [0, shardCount) without converting to string.
func ShardForBytes(key []byte, shardCount int) int {
	if shardCount <= 1 {
		return 0
	}
	h := uint32(fnvOffset32)
	for _, b := range key {
		h ^= uint32(b)
		h *= fnvPrime32
	}
	return int(h % uint32(shardCount))
}
