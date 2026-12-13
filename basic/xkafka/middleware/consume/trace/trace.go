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

// Package trace provides consume-side OpenTelemetry tracing middleware.
package trace

import (
	"context"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/codesjoy/pkg/basic/xkafka/internal/primitives/headers"
	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

const (
	defaultTracerName = "github.com/codesjoy/pkg/basic/xkafka"
	unknownTopic      = "_unknown"
)

// Config controls consume trace middleware behavior.
type Config struct {
	Tracer     trace.Tracer
	Propagator propagation.TextMapPropagator
}

// Middleware traces consume handler execution with OpenTelemetry.
type Middleware struct {
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// New creates consume tracing middleware.
func New(cfg Config) *Middleware {
	tracerProvider := cfg.Tracer
	if tracerProvider == nil {
		tracerProvider = otel.Tracer(defaultTracerName)
	}
	propagator := cfg.Propagator
	if propagator == nil {
		propagator = otel.GetTextMapPropagator()
	}

	return &Middleware{tracer: tracerProvider, propagator: propagator}
}

// Handle extracts trace context from message headers and traces one consume attempt.
func (m *Middleware) Handle(
	ctx context.Context,
	msg *consume.MessageContext,
	next consume.Next,
) error {
	if m == nil {
		return next(ctx, msg)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if msg != nil && msg.Message != nil {
		carrier := newHeaderCarrier(&msg.Message.Headers)
		ctx = m.propagator.Extract(ctx, &carrier)
	}

	var attrs [7]attribute.KeyValue
	n := fillSpanAttrs(&attrs, msg)
	spanCtx, span := m.tracer.Start(ctx, spanName(msg), trace.WithAttributes(attrs[:n]...))
	defer span.End()

	err := next(spanCtx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}

	span.SetStatus(codes.Ok, "")
	return nil
}

func spanName(msg *consume.MessageContext) string {
	return "xkafka.consume " + topicName(msg)
}

func topicName(msg *consume.MessageContext) string {
	if msg == nil || msg.Message == nil || msg.Message.Topic == "" {
		return unknownTopic
	}
	return msg.Message.Topic
}

func fillSpanAttrs(dst *[7]attribute.KeyValue, msg *consume.MessageContext) int {
	dst[0] = attribute.String("messaging.system", "kafka")
	dst[1] = attribute.String("messaging.destination.name", topicName(msg))
	if msg == nil {
		return 2
	}

	dst[2] = attribute.String("xkafka.logical_key", msg.LogicalKey)
	dst[3] = attribute.Int("xkafka.shard", msg.Shard)
	dst[4] = attribute.Int("xkafka.attempt", msg.Attempt)
	if msg.Message == nil {
		return 5
	}

	dst[5] = attribute.Int("messaging.kafka.partition", int(msg.Message.Partition))
	dst[6] = attribute.Int64("messaging.kafka.message.offset", msg.Message.Offset)
	return 7
}

type headerCarrier = headers.PtrCarrier

func newHeaderCarrier(in *[]*sarama.RecordHeader) headerCarrier {
	return headerCarrier{Headers: in}
}
