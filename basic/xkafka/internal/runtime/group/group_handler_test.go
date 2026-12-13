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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

func TestHandlerCleanupDrainsInFlightQueueAndMarksContiguousOffset(t *testing.T) {
	t.Parallel()

	var processed atomic.Int32
	handler := NewHandler(Config{
		ShardCount:     4,
		ShardQueueSize: 32,
		Business: func(_ context.Context, _ *consume.MessageContext) error {
			time.Sleep(2 * time.Millisecond)
			processed.Add(1)
			return nil
		},
	})

	session := &testSession{ctx: context.Background()}
	claim := &testClaim{
		topic:     "orders",
		partition: 0,
		messages:  make(chan *sarama.ConsumerMessage, 12),
	}
	for i := int64(0); i < 12; i++ {
		claim.messages <- &sarama.ConsumerMessage{
			Topic:     "orders",
			Partition: 0,
			Offset:    i,
			Key:       []byte{byte('a' + (i % 4))},
		}
	}
	close(claim.messages)

	require.NoError(t, handler.Setup(session))
	require.NoError(t, handler.ConsumeClaim(session, claim))
	require.NoError(t, handler.Cleanup(session))

	require.Equal(t, int32(12), processed.Load())
	require.Equal(t, int64(12), session.lastMarkedOffset())
}

func TestHandlerErrorBranches(t *testing.T) {
	t.Parallel()

	t.Run("uninitialized session runtime", func(t *testing.T) {
		h := NewHandler(Config{})
		require.Nil(t, h.FatalErr())
		require.NoError(t, h.Cleanup(&testSession{ctx: context.Background()}))
		err := h.ConsumeClaim(&testSession{ctx: context.Background()}, &testClaim{})
		require.ErrorContains(t, err, "not initialized")
	})

	t.Run("key extractor error aborts session", func(t *testing.T) {
		h := NewHandler(Config{
			ExtractLogicalKey: func(*sarama.ConsumerMessage) (string, error) {
				return "", context.DeadlineExceeded
			},
		})
		session := &testSession{ctx: context.Background()}
		claim := &testClaim{
			topic:    "orders",
			messages: make(chan *sarama.ConsumerMessage, 2),
		}
		claim.messages <- nil
		claim.messages <- &sarama.ConsumerMessage{Topic: "other", Partition: 1, Offset: 0}

		require.NoError(t, h.Setup(session))
		err := h.ConsumeClaim(session, claim)
		require.ErrorContains(t, err, "extract logical key")
		require.Error(t, h.Cleanup(session))
		require.Error(t, h.FatalErr())
	})

	t.Run("invalid shard router index aborts session", func(t *testing.T) {
		h := NewHandler(Config{
			ShardCount:  2,
			ShardForKey: func(string) int { return 99 },
		})
		session := &testSession{ctx: context.Background()}
		claim := &testClaim{
			topic:    "orders",
			messages: make(chan *sarama.ConsumerMessage, 1),
		}
		claim.messages <- &sarama.ConsumerMessage{Topic: "orders", Partition: 0, Offset: 0}

		require.NoError(t, h.Setup(session))
		err := h.ConsumeClaim(session, claim)
		require.ErrorContains(t, err, "invalid shard index")
		require.Error(t, h.Cleanup(session))
	})
}

type testSession struct {
	ctx        context.Context
	mu         sync.Mutex
	lastOffset int64
}

func (s *testSession) Claims() map[string][]int32               { return nil }
func (s *testSession) MemberID() string                         { return "m1" }
func (s *testSession) GenerationID() int32                      { return 1 }
func (s *testSession) ResetOffset(string, int32, int64, string) {}
func (s *testSession) MarkMessage(*sarama.ConsumerMessage, string) {
}
func (s *testSession) Context() context.Context { return s.ctx }
func (s *testSession) Commit()                  {}

func (s *testSession) MarkOffset(_ string, _ int32, offset int64, _ string) {
	s.mu.Lock()
	if offset > s.lastOffset {
		s.lastOffset = offset
	}
	s.mu.Unlock()
}

func (s *testSession) lastMarkedOffset() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastOffset
}

type testClaim struct {
	topic     string
	partition int32
	messages  chan *sarama.ConsumerMessage
}

func (c *testClaim) Topic() string                            { return c.topic }
func (c *testClaim) Partition() int32                         { return c.partition }
func (c *testClaim) InitialOffset() int64                     { return 0 }
func (c *testClaim) HighWaterMarkOffset() int64               { return 0 }
func (c *testClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }
