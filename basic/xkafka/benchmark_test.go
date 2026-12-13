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
	"io"
	"log/slog"
	"testing"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

func BenchmarkProducerProduceSync_NoLogger(b *testing.B) {
	enabled := false
	p, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         &noopSyncProducer{},
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	msg := &produce.Message{
		Key:   []byte("order-1001"),
		Value: make([]byte, 1024),
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.Produce(ctx, msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProducerProduceSync_WarnLevelLogger(b *testing.B) {
	warnLogger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	p, err := NewProducer(ProducerConfig{
		Brokers:      []string{"127.0.0.1:9092"},
		SyncProducer: &noopSyncProducer{},
		DefaultTopic: "orders",
		Logger:       warnLogger,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	msg := &produce.Message{
		Key:   []byte("order-1001"),
		Value: make([]byte, 1024),
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.Produce(ctx, msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProducerProduceSync_InfoLevelLogger(b *testing.B) {
	infoLogger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	p, err := NewProducer(ProducerConfig{
		Brokers:      []string{"127.0.0.1:9092"},
		SyncProducer: &noopSyncProducer{},
		DefaultTopic: "orders",
		Logger:       infoLogger,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	msg := &produce.Message{
		Key:   []byte("order-1001"),
		Value: make([]byte, 1024),
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.Produce(ctx, msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProducerProduceBatchReport_Chain32(b *testing.B) {
	enabled := false
	p, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         &noopSyncProducer{},
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	batch := make([]*produce.Message, 32)
	for i := range batch {
		batch[i] = &produce.Message{
			Key:   []byte("order-key"),
			Value: make([]byte, 512),
		}
	}
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.ProduceBatchReport(ctx, batch...); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProducerProduceBatchReport_BatchTransport32(b *testing.B) {
	enabled := false
	p, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         &noopSyncProducer{},
		DefaultTopic:         "orders",
		BatchTransport:       true,
		LoggerHandlerEnabled: &enabled,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	batch := make([]*produce.Message, 32)
	for i := range batch {
		batch[i] = &produce.Message{
			Key:   []byte("order-key"),
			Value: make([]byte, 512),
		}
	}
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.ProduceBatchReport(ctx, batch...); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProducerProduceAsync_KeySharded(b *testing.B) {
	enabled := false
	p, err := NewProducer(ProducerConfig{
		Brokers:              []string{"127.0.0.1:9092"},
		SyncProducer:         &noopSyncProducer{},
		DefaultTopic:         "orders",
		LoggerHandlerEnabled: &enabled,
		Dispatch: ProducerDispatchConfig{
			Mode:       ProducerDispatchModeKeySharded,
			ShardCount: 16,
			QueueSize:  1024,
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	msg := &produce.Message{
		Key:   []byte("order-1001"),
		Value: []byte("payload"),
	}

	b.ReportAllocs()
	for b.Loop() {
		fut, err := p.ProduceAsync(ctx, msg)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := fut.Await(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGroupConsumerBatchThroughput(b *testing.B) {
	const batchSize = 64
	enabled := false
	cfg := defaultGroupConsumerConfig()
	cfg.Topics = []string{"orders"}
	cfg.ShardCount = 8
	cfg.ShardQueueSize = 128
	cfg.LoggerHandlerEnabled = &enabled

	preallocated := make([]*sarama.ConsumerMessage, batchSize)
	for i := range preallocated {
		preallocated[i] = &sarama.ConsumerMessage{
			Topic:     "orders",
			Partition: 0,
			Offset:    int64(i),
			Key:       []byte{byte('a' + (i % 8))},
			Value:     []byte("payload"),
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		ctx, cancel := context.WithCancel(context.Background())
		session := &benchSession{ctx: ctx}
		claim := &fakeClaim{
			topic:     "orders",
			partition: 0,
			messages:  make(chan *sarama.ConsumerMessage, batchSize),
		}
		for _, m := range preallocated {
			claim.messages <- m
		}
		close(claim.messages)

		group := &fakeConsumerGroup{
			consumeFn: func(_ context.Context, _ []string, h sarama.ConsumerGroupHandler) error {
				if err := h.Setup(session); err != nil {
					return err
				}
				if err := h.ConsumeClaim(session, claim); err != nil {
					_ = h.Cleanup(session)
					return err
				}
				err := h.Cleanup(session)
				cancel()
				return err
			},
		}
		consumer := &GroupConsumer{
			cfg:                    cfg,
			useDefaultKeyExtractor: true,
			group:                  group,
		}
		_ = consumer.Consume(ctx, func(context.Context, *consume.MessageContext) error {
			return nil
		})
	}
}

type noopSyncProducer struct{}

func (*noopSyncProducer) SendMessage(*sarama.ProducerMessage) (int32, int64, error) {
	return 0, 1, nil
}

func (*noopSyncProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	for i, m := range msgs {
		m.Partition = 0
		m.Offset = int64(i + 1)
	}
	return nil
}

func (*noopSyncProducer) Close() error                            { return nil }
func (*noopSyncProducer) TxnStatus() sarama.ProducerTxnStatusFlag { return 0 }
func (*noopSyncProducer) IsTransactional() bool                   { return false }
func (*noopSyncProducer) BeginTxn() error                         { return nil }
func (*noopSyncProducer) CommitTxn() error                        { return nil }
func (*noopSyncProducer) AbortTxn() error                         { return nil }

func (*noopSyncProducer) AddOffsetsToTxn(
	map[string][]*sarama.PartitionOffsetMetadata,
	string,
) error {
	return nil
}

func (*noopSyncProducer) AddMessageToTxn(*sarama.ConsumerMessage, string, *string) error {
	return nil
}

type benchSession struct {
	ctx context.Context
}

func (s *benchSession) Claims() map[string][]int32               { return nil }
func (s *benchSession) MemberID() string                         { return "m" }
func (s *benchSession) GenerationID() int32                      { return 1 }
func (s *benchSession) MarkOffset(string, int32, int64, string)  {}
func (s *benchSession) ResetOffset(string, int32, int64, string) {}
func (s *benchSession) MarkMessage(*sarama.ConsumerMessage, string) {
}
func (s *benchSession) Context() context.Context { return s.ctx }
func (s *benchSession) Commit()                  {}
