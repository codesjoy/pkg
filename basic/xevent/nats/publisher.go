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

package nats

import (
	"context"
	"sync"
	"sync/atomic"

	natsio "github.com/nats-io/nats.go"

	"github.com/codesjoy/pkg/basic/xevent"
	"github.com/codesjoy/pkg/basic/xnats"
	"github.com/codesjoy/pkg/basic/xnats/middleware/publish"
)

type publisherAPI interface {
	Publish(context.Context, *publish.Message) (*publish.Result, error)
}

// PublisherConfig configures the JetStream-backed xevent publisher.
type PublisherConfig struct {
	Publisher       *xnats.JetStreamPublisher
	EventTypeHeader string
	EventIDHeader   string
	// BatchConcurrency caps concurrent in-flight Publish calls in BatchSend.
	// Values <= 0 default to 32.
	BatchConcurrency int
}

// Publisher adapts xevent.Publisher onto xnats.JetStreamPublisher.
type Publisher struct {
	publisher        publisherAPI
	eventTypeHeader  string
	eventIDHeader    string
	batchConcurrency int
}

// NewPublisher creates a JetStream-backed xevent publisher.
func NewPublisher(cfg PublisherConfig) (*Publisher, error) {
	if cfg.Publisher == nil {
		return nil, ErrNilPublisher
	}

	return &Publisher{
		publisher:        cfg.Publisher,
		eventTypeHeader:  normalizeHeaderName(cfg.EventTypeHeader, defaultEventTypeHeader),
		eventIDHeader:    normalizeHeaderName(cfg.EventIDHeader, defaultEventIDHeader),
		batchConcurrency: normalizeBatchConcurrency(cfg.BatchConcurrency),
	}, nil
}

// Publish publishes one xevent.Event to JetStream.
func (p *Publisher) Publish(ctx context.Context, event xevent.Event) error {
	outbound, err := xevent.Encode(event)
	if err != nil {
		return err
	}
	msg, err := p.buildMessage(outbound, false)
	if err != nil {
		return err
	}
	_, err = p.publisher.Publish(ctx, msg)
	return err
}

// Send publishes one xevent.Outbound to JetStream.
func (p *Publisher) Send(ctx context.Context, outbound *xevent.Outbound) error {
	msg, err := p.buildMessage(outbound, true)
	if err != nil {
		return err
	}
	_, err = p.publisher.Publish(ctx, msg)
	return err
}

// BatchSend sends multiple xevent.Outbound payloads to JetStream in one batch.
// It returns a slice of errors, one per outbound; nil means success.
// An empty input returns nil.
func (p *Publisher) BatchSend(ctx context.Context, outbounds []*xevent.Outbound) []error {
	if len(outbounds) == 0 {
		return nil
	}

	errs := make([]error, len(outbounds))
	type batchItem struct {
		index int
		msg   *publish.Message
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
		_, errs[work[0].index] = p.publisher.Publish(ctx, work[0].msg)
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
			_, errs[item.index] = p.publisher.Publish(ctx, item.msg)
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
) (*publish.Message, error) {
	if p == nil || p.publisher == nil {
		return nil, ErrNilPublisher
	}
	if outbound == nil {
		return nil, xevent.ErrNilOutbound
	}
	if outbound.EventType == "" {
		return nil, xevent.ErrEventTypeRequired
	}

	var header natsio.Header
	if eventID := outbound.EventID; eventID != "" && p.eventTypeHeader != p.eventIDHeader {
		vals := [2]string{outbound.EventType, eventID}
		header = natsio.Header{
			p.eventTypeHeader: vals[:1:1],
			p.eventIDHeader:   vals[1:2:2],
		}
	} else {
		header = make(natsio.Header, 1)
		header.Add(p.eventTypeHeader, outbound.EventType)
		if eventID := outbound.EventID; eventID != "" {
			header.Add(p.eventIDHeader, eventID)
		}
	}

	subject := outbound.EventType
	if outbound.Topic != "" {
		subject = outbound.Topic
	}

	payload := outbound.Payload
	if copyPayload {
		payload = cloneBytes(payload)
	}

	return &publish.Message{
		Subject: subject,
		Data:    payload,
		Header:  header,
	}, nil
}

func (p *Publisher) maxBatchConcurrency() int {
	if p.batchConcurrency > 0 {
		return p.batchConcurrency
	}
	return defaultBatchConcurrency
}
