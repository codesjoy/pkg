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

// Package logger provides slog logging for decoded xevent events.
package logger

import (
	"context"
	"log/slog"
	"time"

	"github.com/codesjoy/pkg/basic/xevent"
)

// Middleware logs each typed event message invocation.
type Middleware struct {
	logger   *slog.Logger
	logEvent bool
}

// Config controls event logger middleware behavior.
type Config struct {
	// Logger is the slog logger instance. Nil uses slog.Default().
	Logger *slog.Logger
	// LogEvent controls whether the complete decoded event is included.
	LogEvent bool
}

// New creates a slog-based event middleware.
func New(cfg Config) *Middleware {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Middleware{logger: logger, logEvent: cfg.LogEvent}
}

// Handle invokes the next handler and logs its outcome without dynamic slice
// boxing, short-circuiting when the target log level is disabled.
func (m *Middleware) Handle(
	ctx context.Context,
	eventCtx *xevent.EventContext,
	next xevent.Next,
) error {
	if m == nil || m.logger == nil {
		return next(ctx, eventCtx)
	}

	started := time.Now()
	err := next(ctx, eventCtx)

	level := slog.LevelInfo
	if err != nil {
		level = slog.LevelError
	}
	if !m.logger.Enabled(ctx, level) {
		return err
	}

	var attrs [5]slog.Attr
	n := fillAttrs(&attrs, eventCtx, time.Since(started), m.logEvent)
	if err != nil {
		attrs[n] = slog.Any("err", err)
		n++
	}
	m.logger.LogAttrs(ctx, level, "event handle", attrs[:n]...)
	return err
}

func fillAttrs(
	dst *[5]slog.Attr,
	eventCtx *xevent.EventContext,
	duration time.Duration,
	logEvent bool,
) int {
	dst[0] = slog.Duration("duration", duration)
	if eventCtx == nil {
		return 1
	}

	eventType := ""
	if eventCtx.Message != nil {
		eventType = eventCtx.Message.EventType
	}
	eventID := ""
	if eventCtx.Event != nil {
		if typedEventType := eventCtx.Event.EventType(); typedEventType != "" {
			eventType = typedEventType
		}
		eventID = eventCtx.Event.EventID()
	}
	dst[1] = slog.String("event_type", eventType)
	dst[2] = slog.String("event_id", eventID)
	if logEvent {
		dst[3] = slog.Any("event", eventCtx.Event)
		return 4
	}
	return 3
}

var _ xevent.Middleware = (*Middleware)(nil)
