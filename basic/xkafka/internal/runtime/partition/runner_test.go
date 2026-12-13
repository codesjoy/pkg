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

package partition

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/codesjoy/pkg/basic/xkafka/internal/store"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

func TestRunnerConsumesAndCheckpointsBeforeCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pc := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 3),
		errorsCh: make(chan *sarama.ConsumerError),
	}
	for i := int64(0); i < 3; i++ {
		pc.messages <- &sarama.ConsumerMessage{
			Topic:     "orders",
			Partition: 0,
			Offset:    i,
		}
	}

	offsetStore := store.NewMemoryOffsetStore()
	runner := NewRunner(&fakeConsumer{pc: pc}, Config{
		Topic:                   "orders",
		Partition:               0,
		ShardCount:              2,
		ShardQueueSize:          8,
		InitialOffset:           sarama.OffsetOldest,
		OffsetStore:             offsetStore,
		ReconnectInitialBackoff: time.Millisecond,
		ReconnectMaxBackoff:     5 * time.Millisecond,
		ReconnectMultiplier:     2,
	})

	done := make(chan error, 1)
	go func() {
		done <- runner.Consume(ctx, func(_ context.Context, _ *consume.MessageContext) error {
			return nil
		})
	}()

	require.Eventually(t, func() bool {
		next, found, err := offsetStore.Load(context.Background(), "orders", 0)
		return err == nil && found && next == 3
	}, time.Second, time.Millisecond)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestRunnerStopsImmediatelyOnFatalBusinessError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("fatal handler failure")
	pc := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 1),
		errorsCh: make(chan *sarama.ConsumerError),
	}
	pc.messages <- &sarama.ConsumerMessage{Topic: "orders", Partition: 0, Offset: 0}

	runner := NewRunner(&fakeConsumer{pc: pc}, Config{
		Topic:                   "orders",
		Partition:               0,
		ShardCount:              1,
		ShardQueueSize:          4,
		InitialOffset:           sarama.OffsetOldest,
		OffsetStore:             store.NewMemoryOffsetStore(),
		ReconnectInitialBackoff: time.Second,
		ReconnectMaxBackoff:     time.Second,
		ReconnectMultiplier:     1,
	})

	err := runner.Consume(
		context.Background(),
		func(context.Context, *consume.MessageContext) error {
			return wantErr
		},
	)
	require.ErrorIs(t, err, wantErr)
}

func TestRunnerReconnectsOnTransientErrorsAndValidatesInputs(t *testing.T) {
	t.Parallel()

	var nilRunner *Runner
	require.ErrorContains(t, nilRunner.Consume(context.Background(), nil), "nil")

	r := NewRunner(&fakeConsumer{}, Config{Topic: "orders"})
	require.ErrorIs(t, r.Consume(context.Background(), nil), consume.ErrNilHandlerFunc)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var attempts int
	consumer := &fakeConsumerFunc{
		fn: func() (sarama.PartitionConsumer, error) {
			attempts++
			if attempts == 1 {
				return nil, errors.New("broker unavailable")
			}
			pc := &fakePartitionConsumer{
				messages: make(chan *sarama.ConsumerMessage, 2),
				errorsCh: make(chan *sarama.ConsumerError, 1),
			}
			if attempts == 2 {
				pc.errorsCh <- &sarama.ConsumerError{Err: errors.New("leader moved")}
				return pc, nil
			}
			pc.messages <- nil
			pc.messages <- &sarama.ConsumerMessage{Topic: "orders", Partition: 0, Offset: 0}
			return pc, nil
		},
	}

	offsetStore := store.NewMemoryOffsetStore()
	runner := NewRunner(consumer, Config{
		Topic:                   "orders",
		Partition:               0,
		InitialOffset:           sarama.OffsetOldest,
		OffsetStore:             offsetStore,
		ReconnectInitialBackoff: time.Millisecond,
		ReconnectMaxBackoff:     2 * time.Millisecond,
		ReconnectMultiplier:     2,
	})

	err := runner.Consume(ctx, func(_ context.Context, _ *consume.MessageContext) error {
		cancel()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.GreaterOrEqual(t, attempts, 3)
}

type fakeConsumerFunc struct {
	fakeConsumer
	fn func() (sarama.PartitionConsumer, error)
}

func (f *fakeConsumerFunc) ConsumePartition(
	string,
	int32,
	int64,
) (sarama.PartitionConsumer, error) {
	return f.fn()
}

type fakeConsumer struct {
	pc sarama.PartitionConsumer
}

func (f *fakeConsumer) Topics() ([]string, error)                  { return nil, nil }
func (f *fakeConsumer) Partitions(string) ([]int32, error)         { return nil, nil }
func (f *fakeConsumer) HighWaterMarks() map[string]map[int32]int64 { return nil }
func (f *fakeConsumer) Close() error                               { return nil }
func (f *fakeConsumer) Pause(map[string][]int32)                   {}
func (f *fakeConsumer) Resume(map[string][]int32)                  {}
func (f *fakeConsumer) PauseAll()                                  {}
func (f *fakeConsumer) ResumeAll()                                 {}
func (f *fakeConsumer) ConsumePartition(string, int32, int64) (sarama.PartitionConsumer, error) {
	return f.pc, nil
}

type fakePartitionConsumer struct {
	once     sync.Once
	messages chan *sarama.ConsumerMessage
	errorsCh chan *sarama.ConsumerError
}

func (p *fakePartitionConsumer) AsyncClose() {
	p.once.Do(func() {
		close(p.messages)
		close(p.errorsCh)
	})
}

func (p *fakePartitionConsumer) Close() error                             { p.AsyncClose(); return nil }
func (p *fakePartitionConsumer) Messages() <-chan *sarama.ConsumerMessage { return p.messages }
func (p *fakePartitionConsumer) Errors() <-chan *sarama.ConsumerError     { return p.errorsCh }
func (p *fakePartitionConsumer) HighWaterMarkOffset() int64               { return 0 }
func (p *fakePartitionConsumer) IsPaused() bool                           { return false }
func (p *fakePartitionConsumer) Pause()                                   {}
func (p *fakePartitionConsumer) Resume()                                  {}
