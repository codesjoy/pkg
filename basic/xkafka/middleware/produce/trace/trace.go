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

// Package trace provides produce-side OpenTelemetry tracing middleware.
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
	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

const (
	defaultTracerName = "github.com/codesjoy/pkg/basic/xkafka"
	unknownTopic      = "_unknown"
)

// Config controls produce trace middleware behavior.
type Config struct {
	Tracer     trace.Tracer
	Propagator propagation.TextMapPropagator
}

// Middleware traces produce handler execution with OpenTelemetry.
type Middleware struct {
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// New creates produce tracing middleware.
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

// Handle injects trace context into message headers and traces one produce attempt.
func (m *Middleware) Handle(
	ctx context.Context,
	msg *produce.MessageContext,
	next produce.Next,
) (*produce.Result, error) {
	if m == nil {
		return next(ctx, msg)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var attrs [5]attribute.KeyValue
	n := fillSpanAttrs(&attrs, msg)
	spanCtx, span := m.tracer.Start(ctx, spanName(msg), trace.WithAttributes(attrs[:n]...))
	defer span.End()

	if msg != nil && msg.Message != nil {
		carrier := newHeaderCarrier(&msg.Message.Headers)
		m.propagator.Inject(spanCtx, &carrier)
	}

	result, err := next(spanCtx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}

	if result != nil {
		span.SetAttributes(
			attribute.Int("messaging.kafka.partition", int(result.Partition)),
			attribute.Int64("messaging.kafka.message.offset", result.Offset),
		)
	}

	span.SetStatus(codes.Ok, "")
	return result, nil
}

func spanName(msg *produce.MessageContext) string {
	return "xkafka.produce " + topicName(msg)
}

func topicName(msg *produce.MessageContext) string {
	if msg == nil || msg.Message == nil || msg.Message.Topic == "" {
		return unknownTopic
	}
	return msg.Message.Topic
}

func fillSpanAttrs(dst *[5]attribute.KeyValue, msg *produce.MessageContext) int {
	dst[0] = attribute.String("messaging.system", "kafka")
	dst[1] = attribute.String("messaging.destination.name", topicName(msg))
	if msg == nil {
		return 2
	}

	dst[2] = attribute.String("xkafka.dispatch_key", msg.DispatchKey)
	dst[3] = attribute.Int("xkafka.worker", msg.Worker)
	dst[4] = attribute.Int("xkafka.attempt", msg.Attempt)
	return 5
}

type headerCarrier = headers.ValueCarrier

func newHeaderCarrier(in *[]sarama.RecordHeader) headerCarrier {
	return headerCarrier{Headers: in}
}
