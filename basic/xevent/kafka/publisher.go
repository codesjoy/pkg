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

package kafka

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/IBM/sarama"

	"github.com/codesjoy/pkg/basic/xevent"
	"github.com/codesjoy/pkg/basic/xkafka"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

type producerAPI interface {
	Produce(context.Context, *produce.Message) (*produce.Result, error)
}

// PublisherConfig configures the Kafka-backed xevent publisher.
type PublisherConfig struct {
	Producer        *xkafka.Producer
	Topic           string
	EventTypeHeader string
	EventIDHeader   string
	// BatchConcurrency caps concurrent in-flight Produce calls in BatchSend.
	// Values <= 0 default to 32.
	BatchConcurrency int
}

// Publisher adapts xevent.Publisher onto xkafka.Producer.
type Publisher struct {
	producer         producerAPI
	topic            string
	eventTypeHeader  []byte
	eventIDHeader    []byte
	batchConcurrency int
}

// NewPublisher creates a Kafka-backed xevent publisher.
func NewPublisher(cfg PublisherConfig) (*Publisher, error) {
	if cfg.Producer == nil {
		return nil, ErrNilProducer
	}

	return &Publisher{
		producer:         cfg.Producer,
		topic:            strings.TrimSpace(cfg.Topic),
		eventTypeHeader:  []byte(normalizeHeaderName(cfg.EventTypeHeader, defaultEventTypeHeader)),
		eventIDHeader:    []byte(normalizeHeaderName(cfg.EventIDHeader, defaultEventIDHeader)),
		batchConcurrency: normalizeBatchConcurrency(cfg.BatchConcurrency),
	}, nil
}

// Publish publishes one xevent.Event to Kafka.
func (p *Publisher) Publish(ctx context.Context, event xevent.Event) error {
	outbound, err := xevent.Encode(event)
	if err != nil {
		return err
	}
	msg, err := p.buildMessage(outbound, false)
	if err != nil {
		return err
	}
	_, err = p.producer.Produce(ctx, msg)
	return err
}

// Send publishes one xevent.Outbound to Kafka.
func (p *Publisher) Send(ctx context.Context, outbound *xevent.Outbound) error {
	msg, err := p.buildMessage(outbound, true)
	if err != nil {
		return err
	}
	_, err = p.producer.Produce(ctx, msg)
	return err
}

// BatchSend sends multiple xevent.Outbound payloads to Kafka in one batch.
// It returns a slice of errors, one per outbound; nil means success.
// An empty input returns nil.
func (p *Publisher) BatchSend(ctx context.Context, outbounds []*xevent.Outbound) []error {
	if len(outbounds) == 0 {
		return nil
	}

	errs := make([]error, len(outbounds))
	type batchItem struct {
		index int
		msg   *produce.Message
	}
	work := make([]batchItem, 0, len(outbounds))
	for i, outbound := range outbounds {
		msg, err := p.buildMessage(outbound, true)
		if err != nil {
			errs[i] = err
			continue
		}
		work = append(work, batchItem{index: i, msg: msg})
	}

	if len(work) == 0 {
		return errs
	}
	if len(work) == 1 {
		_, errs[work[0].index] = p.producer.Produce(ctx, work[0].msg)
		return errs
	}

	workers := p.maxBatchConcurrency()
	if workers > len(work) {
		workers = len(work)
	}

	var next atomic.Int64
	runWorker := func() {
		for {
			pos := int(next.Add(1) - 1)
			if pos >= len(work) {
				return
			}
			item := work[pos]
			_, errs[item.index] = p.producer.Produce(ctx, item.msg)
		}
	}

	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for w := 0; w < workers-1; w++ {
		go func() {
			defer wg.Done()
			runWorker()
		}()
	}
	runWorker()
	wg.Wait()
	return errs
}

func (p *Publisher) buildMessage(
	outbound *xevent.Outbound,
	copyPayload bool,
) (*produce.Message, error) {
	if p == nil || p.producer == nil {
		return nil, ErrNilProducer
	}
	if outbound == nil {
		return nil, xevent.ErrNilOutbound
	}
	if outbound.EventType == "" {
		return nil, xevent.ErrEventTypeRequired
	}

	topic := p.topic
	if outbound.Topic != "" {
		if outboundTopic := strings.TrimSpace(outbound.Topic); outboundTopic != "" {
			topic = outboundTopic
		}
	}
	if topic == "" {
		return nil, ErrTopicRequired
	}

	payload := outbound.Payload
	if copyPayload {
		payload = cloneBytes(payload)
	}

	var headers []sarama.RecordHeader
	if eventID := outbound.EventID; eventID != "" {
		headers = []sarama.RecordHeader{
			{Key: p.eventTypeHeader, Value: []byte(outbound.EventType)},
			{Key: p.eventIDHeader, Value: []byte(eventID)},
		}
	} else {
		headers = []sarama.RecordHeader{
			{Key: p.eventTypeHeader, Value: []byte(outbound.EventType)},
		}
	}

	msg := &produce.Message{
		Topic:   topic,
		Value:   payload,
		Headers: headers,
	}
	if partitionKey := outbound.PartitionKey; partitionKey != "" {
		msg.Key = []byte(partitionKey)
	}
	return msg, nil
}

func (p *Publisher) maxBatchConcurrency() int {
	if p.batchConcurrency > 0 {
		return p.batchConcurrency
	}
	return defaultBatchConcurrency
}
