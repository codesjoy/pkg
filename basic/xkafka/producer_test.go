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

package xkafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
	ptrace "github.com/codesjoy/pkg/basic/xkafka/middleware/produce/trace"
)

func TestNewProducerValidate(t *testing.T) {
	t.Parallel()

	_, err := NewProducer(ProducerConfig{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "producer brokers are required")
}

func TestProducerProduceDefaultTopic(t *testing.T) {
	t.Parallel()

	enabled := false
	mock := &fakeProducerSyncProducer{}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		RetryConfig: RetryConfig{
			MaxRetries:     0,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     time.Millisecond,
			Multiplier:     1,
		},
		ExhaustedPolicy: ProducerExhaustedPolicyStop,
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	result, err := producerInstance.Produce(
		context.Background(),
		&produce.Message{Value: []byte("v")},
	)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, "orders", result.Topic)
	require.NotNil(t, mock.lastMsg)
	require.Equal(t, "orders", mock.lastMsg.Topic)
}

func TestProducerProduceNilMessage(t *testing.T) {
	t.Parallel()

	enabled := false
	mock := &fakeProducerSyncProducer{}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		LoggerHandlerEnabled: &enabled,
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	result, err := producerInstance.Produce(context.Background(), nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, ErrNilProducerMessage)
}

func TestProducerProduceBatchFailFast(t *testing.T) {
	t.Parallel()

	enabled := false
	mock := &fakeProducerSyncProducer{
		sendFn: func(msg *sarama.ProducerMessage) (int32, int64, error) {
			if msg.Key != nil {
				encoded, _ := msg.Key.Encode()
				if string(encoded) == "2" {
					return 0, 0, errors.New("send failed")
				}
			}
			return 0, 1, nil
		},
	}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		RetryConfig: RetryConfig{
			MaxRetries:     0,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     time.Millisecond,
			Multiplier:     1,
		},
		ExhaustedPolicy: ProducerExhaustedPolicyStop,
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	results, err := producerInstance.ProduceBatch(
		context.Background(),
		&produce.Message{Key: []byte("1"), Value: []byte("a")},
		&produce.Message{Key: []byte("2"), Value: []byte("b")},
		&produce.Message{Key: []byte("3"), Value: []byte("c")},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "produce batch index 1")
	require.Len(t, results, 3)
	require.NotNil(t, results[0])
	require.Nil(t, results[1])
	require.Nil(t, results[2])
}

func TestProducerProduceBatchReportReturnsPerItemResults(t *testing.T) {
	t.Parallel()

	enabled := false
	mock := &fakeProducerSyncProducer{
		sendFn: func(msg *sarama.ProducerMessage) (int32, int64, error) {
			if msg.Key != nil {
				encoded, _ := msg.Key.Encode()
				if string(encoded) == "2" {
					return 0, 0, errors.New("send failed")
				}
			}
			return 0, 1, nil
		},
	}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		RetryConfig: RetryConfig{
			MaxRetries:     0,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     time.Millisecond,
			Multiplier:     1,
		},
		ExhaustedPolicy: ProducerExhaustedPolicyStop,
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	results, err := producerInstance.ProduceBatchReport(
		context.Background(),
		&produce.Message{Key: []byte("1"), Value: []byte("a")},
		&produce.Message{Key: []byte("2"), Value: []byte("b")},
		&produce.Message{Key: []byte("3"), Value: []byte("c")},
	)
	require.NoError(t, err)
	require.Len(t, results, 3)
	require.NotNil(t, results[0].Result)
	require.NoError(t, results[0].Err)
	require.Nil(t, results[1].Result)
	require.EqualError(
		t,
		results[1].Err,
		"produce message exhausted retries: send message: send failed",
	)
	require.NotNil(t, results[2].Result)
	require.NoError(t, results[2].Err)

	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Equal(t, 3, mock.sendCalls)
}

func TestProducerProduceBatchReportCanceledBeforeStart(t *testing.T) {
	t.Parallel()

	enabled := false
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         &fakeProducerSyncProducer{},
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	results, err := producerInstance.ProduceBatchReport(
		ctx,
		&produce.Message{Value: []byte("a")},
	)
	require.Nil(t, results)
	require.ErrorIs(t, err, context.Canceled)
}

func TestProducerProduceAsyncAndClose(t *testing.T) {
	t.Parallel()

	enabled := false
	mock := &fakeProducerSyncProducer{}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		Dispatch: ProducerDispatchConfig{
			Mode:      ProducerDispatchModeSerial,
			QueueSize: 8,
		},
	})
	require.NoError(t, err)

	future, err := producerInstance.ProduceAsync(
		context.Background(),
		&produce.Message{Value: []byte("v")},
	)
	require.NoError(t, err)
	result, err := future.Await(context.Background())
	require.NoError(t, err)
	require.NotNil(t, result)

	require.NoError(t, producerInstance.Close())
	require.NoError(t, producerInstance.Close())

	_, err = producerInstance.ProduceAsync(
		context.Background(),
		&produce.Message{Value: []byte("v")},
	)
	require.ErrorIs(t, err, ErrProducerClosed)
}

func TestProducerProduceAsyncQueueBackpressure(t *testing.T) {
	t.Parallel()

	enabled := false
	block := make(chan struct{})
	mock := &fakeProducerSyncProducer{
		sendFn: func(*sarama.ProducerMessage) (int32, int64, error) {
			<-block
			return 0, 0, nil
		},
	}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		Dispatch: ProducerDispatchConfig{
			Mode:      ProducerDispatchModeSerial,
			QueueSize: 1,
		},
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	_, err = producerInstance.ProduceAsync(
		context.Background(),
		&produce.Message{Value: []byte("1")},
	)
	require.NoError(t, err)
	_, err = producerInstance.ProduceAsync(
		context.Background(),
		&produce.Message{Value: []byte("2")},
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = producerInstance.ProduceAsync(ctx, &produce.Message{Value: []byte("3")})
	require.ErrorIs(t, err, context.DeadlineExceeded)

	close(block)
}

func TestProducerLazyRuntimeAndAsyncTracePropagation(t *testing.T) {
	t.Parallel()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	tracer := tp.Tracer("producer-async-test")

	enabled := false
	mock := &fakeProducerSyncProducer{}
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		Dispatch: ProducerDispatchConfig{
			Mode:        ProducerDispatchModeParallel,
			WorkerCount: 2,
			QueueSize:   8,
		},
		GlobalHandlers: []produce.Handler{
			ptrace.New(ptrace.Config{
				Tracer:     tracer,
				Propagator: propagation.TraceContext{},
			}),
		},
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	// Sync Produce must not initialize the async worker runtime.
	_, err = producerInstance.Produce(context.Background(), &produce.Message{Value: []byte("sync")})
	require.NoError(t, err)
	require.Nil(t, producerInstance.runtimePtr.Load())

	// ProduceAsync lazily starts runtime and preserves caller trace span context.
	parentCtx, parentSpan := tracer.Start(context.Background(), "http-request")
	parentSpanCtx := parentSpan.SpanContext()

	fut1, err := producerInstance.ProduceAsync(
		parentCtx,
		&produce.Message{Value: []byte("async-1")},
	)
	require.NoError(t, err)
	parentSpan.End()
	require.NotNil(t, producerInstance.runtimePtr.Load())

	_, err = fut1.Await(context.Background())
	require.NoError(t, err)

	fut2, err := producerInstance.ProduceAsync(
		parentCtx,
		&produce.Message{Value: []byte("async-2")},
	)
	require.NoError(t, err)
	_, err = fut2.Await(context.Background())
	require.NoError(t, err)

	var asyncSpans []sdktrace.ReadOnlySpan
	for _, sp := range recorder.Ended() {
		if sp.Name() == "xkafka.produce orders" {
			asyncSpans = append(asyncSpans, sp)
		}
	}
	// 1 sync + 2 async spans
	require.Len(t, asyncSpans, 3)
	require.Equal(t, parentSpanCtx.TraceID(), asyncSpans[1].SpanContext().TraceID())
	require.Equal(t, parentSpanCtx.SpanID(), asyncSpans[1].Parent().SpanID())
}

func TestProducerBatchTransportFastPathWithPartialRetry(t *testing.T) {
	t.Parallel()

	enabled := false
	var batchCalls int
	var item2Attempts int
	mock := &fakeProducerSyncProducer{
		sendBatchFn: func(msgs []*sarama.ProducerMessage) error {
			batchCalls++
			var errs sarama.ProducerErrors
			for i, m := range msgs {
				key, _ := m.Key.Encode()
				if string(key) == "2" {
					item2Attempts++
					if item2Attempts == 1 {
						errs = append(errs, &sarama.ProducerError{
							Msg: m,
							Err: errors.New("transient broker error"),
						})
						continue
					}
				}
				m.Partition = 0
				m.Offset = int64(100 + i)
			}
			if len(errs) > 0 {
				return errs
			}
			return nil
		},
	}

	var hookStages []ProducerFailureStage
	producerInstance, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         mock,
		DefaultTopic:         "orders",
		BatchTransport:       true,
		LoggerHandlerEnabled: &enabled,
		RetryConfig: RetryConfig{
			MaxRetries:     1,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     time.Millisecond,
			Multiplier:     1,
		},
		ExhaustedPolicy: ProducerExhaustedPolicyStop,
		FailureHook: func(_ context.Context, ev ProducerFailureEvent) {
			hookStages = append(hookStages, ev.Stage)
		},
	})
	require.NoError(t, err)
	defer producerInstance.Close()

	results, err := producerInstance.ProduceBatchReport(
		context.Background(),
		&produce.Message{Key: []byte("1"), Value: []byte("a")},
		&produce.Message{Key: []byte("2"), Value: []byte("b")},
		nil,
		&produce.Message{Key: []byte("3"), Value: []byte("c")},
	)
	require.NoError(t, err)
	require.Len(t, results, 4)

	require.NotNil(t, results[0].Result)
	require.Equal(t, 1, results[0].Result.Attempt)

	require.NotNil(t, results[1].Result)
	require.Equal(t, 2, results[1].Result.Attempt)

	require.ErrorIs(t, results[2].Err, ErrNilProducerMessage)

	require.NotNil(t, results[3].Result)
	require.Equal(t, 1, results[3].Result.Attempt)

	require.Equal(t, 2, batchCalls)
	require.Equal(t, []ProducerFailureStage{ProducerFailureStageRetry}, hookStages)
}

func TestProducerBatchTransportExhaustedPoliciesAndFallback(t *testing.T) {
	t.Parallel()

	t.Run("stop and drop exhausted policies with logging enabled", func(t *testing.T) {
		for _, policy := range []ProducerExhaustedPolicy{
			ProducerExhaustedPolicyStop,
			ProducerExhaustedPolicyDrop,
		} {
			mock := &fakeProducerSyncProducer{
				sendBatchFn: func(msgs []*sarama.ProducerMessage) error {
					return sarama.ProducerErrors{
						{Msg: msgs[0], Err: errors.New("permanent failure")},
					}
				},
			}
			p, err := NewProducer(ProducerConfig{
				Brokers:        []string{"127.0.0.1:9092"},
				SyncProducer:   mock,
				DefaultTopic:   "orders",
				BatchTransport: true,
				RetryConfig: RetryConfig{
					MaxRetries:     0,
					InitialBackoff: time.Millisecond,
					MaxBackoff:     time.Millisecond,
					Multiplier:     1,
				},
				ExhaustedPolicy: policy,
			})
			require.NoError(t, err)

			out, err := p.ProduceBatchReport(
				context.Background(),
				&produce.Message{Key: []byte("k1"), Value: []byte("v1")},
			)
			require.NoError(t, err)
			require.Len(t, out, 1)
			require.Error(t, out[0].Err)
			if policy == ProducerExhaustedPolicyDrop {
				require.ErrorIs(t, out[0].Err, ErrProducerDropped)
			}
			require.NoError(t, p.Close())
		}
	})

	t.Run("falls back to middleware chain when custom handlers exist", func(t *testing.T) {
		var customCalled bool
		mock := &fakeProducerSyncProducer{}
		p, err := NewProducer(ProducerConfig{
			Brokers:        []string{"127.0.0.1:9092"},
			SyncProducer:   mock,
			DefaultTopic:   "orders",
			BatchTransport: true,
			GlobalHandlers: []produce.Handler{
				produce.Func(
					func(ctx context.Context, msg *produce.MessageContext, next produce.Next) (*produce.Result, error) {
						customCalled = true
						return next(ctx, msg)
					},
				),
			},
		})
		require.NoError(t, err)

		out, err := p.ProduceBatchReport(
			context.Background(),
			&produce.Message{
				Key:     []byte("k"),
				Value:   []byte("v"),
				Headers: []sarama.RecordHeader{{Key: []byte("h"), Value: []byte("1")}},
			},
		)
		require.NoError(t, err)
		require.Len(t, out, 1)
		require.True(t, customCalled)
		require.Equal(t, 1, mock.sendCalls)

		// Clone with headers on ProduceAsync
		fut, err := p.ProduceAsync(context.Background(), &produce.Message{
			Key:     []byte("k"),
			Value:   []byte("v"),
			Headers: []sarama.RecordHeader{{Key: []byte("h"), Value: []byte("1")}},
		})
		require.NoError(t, err)
		_, err = fut.Await(context.Background())
		require.NoError(t, err)

		require.NoError(t, p.Close())
		_, err = p.Produce(context.Background(), &produce.Message{Value: []byte("after-close")})
		require.ErrorIs(t, err, ErrProducerClosed)
		_, err = p.ProduceBatch(
			context.Background(),
			&produce.Message{Value: []byte("after-close")},
		)
		require.ErrorIs(t, err, ErrProducerClosed)
		_, err = p.ProduceBatchReport(
			context.Background(),
			&produce.Message{Value: []byte("after-close")},
		)
		require.ErrorIs(t, err, ErrProducerClosed)
	})
}

type fakeProducerSyncProducer struct {
	mu sync.Mutex

	lastMsg     *sarama.ProducerMessage
	sendErr     error
	sendFn      func(*sarama.ProducerMessage) (int32, int64, error)
	sendBatchFn func([]*sarama.ProducerMessage) error
	sendCalls   int
	closeCalls  int
}

func (m *fakeProducerSyncProducer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	m.mu.Lock()
	m.lastMsg = msg
	sendFn := m.sendFn
	sendErr := m.sendErr
	m.sendCalls++
	m.mu.Unlock()

	if sendFn != nil {
		return sendFn(msg)
	}
	if sendErr != nil {
		return 0, 0, sendErr
	}
	return 1, 2, nil
}

func (m *fakeProducerSyncProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	m.mu.Lock()
	fn := m.sendBatchFn
	m.mu.Unlock()
	if fn != nil {
		return fn(msgs)
	}
	return nil
}

func (m *fakeProducerSyncProducer) Close() error {
	m.mu.Lock()
	m.closeCalls++
	m.mu.Unlock()
	return nil
}

func (m *fakeProducerSyncProducer) TxnStatus() sarama.ProducerTxnStatusFlag {
	return 0
}

func (m *fakeProducerSyncProducer) IsTransactional() bool {
	return false
}

func (m *fakeProducerSyncProducer) BeginTxn() error {
	return nil
}

func (m *fakeProducerSyncProducer) CommitTxn() error {
	return nil
}

func (m *fakeProducerSyncProducer) AbortTxn() error {
	return nil
}

func (m *fakeProducerSyncProducer) AddOffsetsToTxn(
	_ map[string][]*sarama.PartitionOffsetMetadata,
	_ string,
) error {
	return nil
}

func (m *fakeProducerSyncProducer) AddMessageToTxn(
	_ *sarama.ConsumerMessage,
	_ string,
	_ *string,
) error {
	return nil
}
