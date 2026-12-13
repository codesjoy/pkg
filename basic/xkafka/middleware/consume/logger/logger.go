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

	"github.com/codesjoy/pkg/basic/xkafka/middleware/consume"
)

// Middleware logs message handling outcomes with slog.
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
	msg *consume.MessageContext,
	next consume.Next,
) error {
	if m == nil || m.logger == nil {
		return next(ctx, msg)
	}

	start := time.Now()
	err := next(ctx, msg)

	level := slog.LevelInfo
	if err != nil {
		level = slog.LevelError
	}
	if !m.logger.Enabled(ctx, level) {
		return err
	}

	var attrs [9]slog.Attr
	n := fillAttrs(&attrs, msg, time.Since(start))
	if err != nil {
		attrs[n] = slog.String("result", "error")
		attrs[n+1] = slog.String("error", err.Error())
		m.logger.LogAttrs(ctx, slog.LevelError, "xkafka handle failed", attrs[:n+2]...)
		return err
	}

	attrs[n] = slog.String("result", "success")
	m.logger.LogAttrs(ctx, slog.LevelInfo, "xkafka handle success", attrs[:n+1]...)
	return nil
}

func fillAttrs(dst *[9]slog.Attr, msg *consume.MessageContext, duration time.Duration) int {
	dst[0] = slog.Duration("duration", duration)
	if msg == nil || msg.Message == nil {
		return 1
	}

	dst[1] = slog.String("topic", msg.Message.Topic)
	dst[2] = slog.Int64("partition", int64(msg.Message.Partition))
	dst[3] = slog.Int64("offset", msg.Message.Offset)
	dst[4] = slog.String("logical_key", msg.LogicalKey)
	dst[5] = slog.Int("shard", msg.Shard)
	dst[6] = slog.Int("attempt", msg.Attempt)
	return 7
}
