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

package logger

import (
	"context"
	"log/slog"
	"time"

	phandler "github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

// Middleware logs producer handling outcomes with slog.
type Middleware struct {
	logger *slog.Logger
}

// New creates a slog-based logging middleware.
func New(logger *slog.Logger) *Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return &Middleware{logger: logger}
}

// Handle logs result and forwards execution to next, avoiding attribute boxing
// and short-circuiting when the target log level is disabled.
func (m *Middleware) Handle(
	ctx context.Context,
	msg *phandler.MessageContext,
	next phandler.Next,
) (*phandler.Result, error) {
	if m == nil || m.logger == nil {
		return next(ctx, msg)
	}

	start := time.Now()
	result, err := next(ctx, msg)

	level := slog.LevelInfo
	if err != nil {
		level = slog.LevelError
	}
	if !m.logger.Enabled(ctx, level) {
		return result, err
	}

	var attrs [10]slog.Attr
	n := fillAttrs(&attrs, msg, result, time.Since(start))
	if err != nil {
		attrs[n] = slog.String("result", "error")
		attrs[n+1] = slog.String("error", err.Error())
		m.logger.LogAttrs(ctx, slog.LevelError, "xkafka produce failed", attrs[:n+2]...)
		return nil, err
	}

	attrs[n] = slog.String("result", "success")
	m.logger.LogAttrs(ctx, slog.LevelInfo, "xkafka produce success", attrs[:n+1]...)
	return result, nil
}

func fillAttrs(
	dst *[10]slog.Attr,
	msg *phandler.MessageContext,
	result *phandler.Result,
	duration time.Duration,
) int {
	dst[0] = slog.Duration("duration", duration)
	n := 1

	if msg != nil {
		dst[n] = slog.Int("attempt", msg.Attempt)
		dst[n+1] = slog.String("dispatch_key", msg.DispatchKey)
		dst[n+2] = slog.Int("worker", msg.Worker)
		n += 3
		if msg.Message != nil {
			dst[n] = slog.String("topic", msg.Message.Topic)
			dst[n+1] = slog.String("key", string(msg.Message.Key))
			n += 2
		}
	}

	if result != nil {
		dst[n] = slog.Int64("partition", int64(result.Partition))
		dst[n+1] = slog.Int64("offset", result.Offset)
		n += 2
	}

	return n
}
