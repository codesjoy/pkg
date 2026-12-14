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

package xgorm

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// Timeout attribution values recorded on context deadline/cancellation errors.
const (
	TimeoutSourceUpstreamDeadline  = "upstream_deadline"
	TimeoutSourceLocalQueryTimeout = "local_query_timeout"
	TimeoutSourceUpstreamCanceled  = "upstream_canceled"
)

// Logger implements gorm/logger.Interface using slog for structured logging.
//
// It provides GORM-compatible logging with support for:
// - Configurable log levels (Silent, Error, Warn, Info)
// - Lazy SQL formatting (only evaluates GORM's SQL Explain closure when a log entry will be emitted)
// - Slow query detection with configurable threshold
// - Optional filtering of gorm.ErrRecordNotFound errors
// - Cold-path timeout attribution (distinguishing upstream budget exhaustion vs local query timeout)
// - Thread-safe LogMode() that returns new instances
type Logger struct {
	config LoggerConfig
}

// LoggerConfig holds configuration for the GORM logger.
type LoggerConfig struct {
	// Logger is the slog logger to use for structured logging.
	Logger *slog.Logger

	// LogLevel is the minimum GORM log level to record.
	LogLevel gormlogger.LogLevel

	// SlowThreshold is the duration threshold for slow query logging.
	// Queries taking longer than this are logged at Warn level.
	// Set to 0 to disable slow query logging.
	SlowThreshold time.Duration

	// IgnoreRecordNotFoundError ignores gorm.ErrRecordNotFound errors.
	// When enabled, "record not found" errors are not logged.
	IgnoreRecordNotFoundError bool
}

// NewLogger creates a new GORM logger with slog support.
func NewLogger(
	logger *slog.Logger,
	logLevel gormlogger.LogLevel,
	slowThreshold time.Duration,
	ignoreNotFound bool,
) *Logger {
	if logger == nil {
		logger = slog.Default()
	}

	return &Logger{
		config: LoggerConfig{
			Logger:                    logger,
			LogLevel:                  logLevel,
			SlowThreshold:             slowThreshold,
			IgnoreRecordNotFoundError: ignoreNotFound,
		},
	}
}

// LogMode sets the log level and returns a new logger instance.
// This implements gorm/logger.Interface and ensures thread safety
// by returning a new instance instead of modifying the existing one.
func (l *Logger) LogMode(level gormlogger.LogLevel) gormlogger.Interface {
	cfg := l.config
	cfg.LogLevel = level
	return &Logger{config: cfg}
}

// Info logs a message at Info level.
func (l *Logger) Info(ctx context.Context, msg string, data ...any) {
	l.log(ctx, gormlogger.Info, slog.LevelInfo, msg, data...)
}

// Warn logs a message at Warn level.
func (l *Logger) Warn(ctx context.Context, msg string, data ...any) {
	l.log(ctx, gormlogger.Warn, slog.LevelWarn, msg, data...)
}

// Error logs a message at Error level.
func (l *Logger) Error(ctx context.Context, msg string, data ...any) {
	l.log(ctx, gormlogger.Error, slog.LevelError, msg, data...)
}

// Trace logs SQL query execution with timing and error information.
// The expensive SQL formatting closure fc is evaluated lazily only after level,
// slow-threshold, and slog.Handler.Enabled checks pass.
func (l *Logger) Trace(
	ctx context.Context,
	begin time.Time,
	fc func() (string, int64),
	err error,
) {
	if l.config.LogLevel <= gormlogger.Silent {
		return
	}

	elapsed := time.Since(begin)
	level, msg, ok := l.traceDecision(elapsed, err)
	if !ok {
		return
	}

	ctx = ensureContext(ctx)
	slogLogger := l.slogLogger()
	if !slogLogger.Enabled(ctx, level) {
		return
	}

	var sql string
	var rows int64
	if fc != nil {
		sql, rows = fc()
	}
	attrs := l.buildTraceAttrs(ctx, begin, elapsed, sql, rows, err)
	slogLogger.LogAttrs(ctx, level, msg, attrs...)
}

// GetConfig returns a copy of the current logger configuration.
func (l *Logger) GetConfig() *LoggerConfig {
	cfg := l.config
	return &cfg
}

func (l *Logger) slogLogger() *slog.Logger {
	if l.config.Logger == nil {
		return slog.Default()
	}
	return l.config.Logger
}

// log emits a structured log message if the current log level meets the minimum.
func (l *Logger) log(
	ctx context.Context,
	minLevel gormlogger.LogLevel,
	level slog.Level,
	msg string,
	data ...any,
) {
	if l.config.LogLevel < minLevel {
		return
	}
	ctx = ensureContext(ctx)
	slogLogger := l.slogLogger()
	if !slogLogger.Enabled(ctx, level) {
		return
	}
	slogLogger.Log(ctx, level, msg, data...)
}

// ensureContext returns a non-nil context, substituting context.Background() for nil.
func ensureContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// traceDecision determines the slog level and message for a trace event.
func (l *Logger) traceDecision(elapsed time.Duration, err error) (slog.Level, string, bool) {
	switch {
	case err != nil && l.config.LogLevel >= gormlogger.Error:
		if l.config.IgnoreRecordNotFoundError && errors.Is(err, gorm.ErrRecordNotFound) {
			return 0, "", false
		}
		return slog.LevelError, "sql query failed", true
	case elapsed > l.config.SlowThreshold &&
		l.config.SlowThreshold > 0 &&
		l.config.LogLevel >= gormlogger.Warn:
		return slog.LevelWarn, "slow sql query", true
	case l.config.LogLevel >= gormlogger.Info:
		return slog.LevelInfo, "sql query", true
	default:
		return 0, "", false
	}
}

// buildTraceAttrs constructs structured logging attributes for a SQL trace event.
func (l *Logger) buildTraceAttrs(
	ctx context.Context,
	begin time.Time,
	elapsed time.Duration,
	sql string,
	rows int64,
	err error,
) []slog.Attr {
	if err == nil {
		var attrs [5]slog.Attr
		n := fillBaseTraceAttrs(attrs[:], ctx, elapsed, sql, rows)
		return attrs[:n]
	}

	var attrs [8]slog.Attr
	n := fillBaseTraceAttrs(attrs[:], ctx, elapsed, sql, rows)
	attrs[n] = slog.String("error", err.Error())
	n++
	source, budget, hasBudget := classifyContextTimeout(ctx, begin, err)
	if source != "" {
		attrs[n] = slog.String("timeout_source", source)
		n++
		if hasBudget {
			attrs[n] = slog.Duration("ctx_budget", budget)
			n++
		}
	}
	return attrs[:n]
}

func fillBaseTraceAttrs(
	dst []slog.Attr,
	ctx context.Context,
	elapsed time.Duration,
	sql string,
	rows int64,
) int {
	n := 0
	dst[n] = slog.Duration("duration", elapsed)
	n++
	dst[n] = slog.String("sql", sql)
	n++
	dst[n] = slog.Int64("rows", rows)
	n++

	if v, ok := ctx.Value("file").(string); ok {
		dst[n] = slog.String("file", v)
		n++
	}
	if v, ok := ctx.Value("line").(int); ok {
		dst[n] = slog.Int("line", v)
		n++
	}
	return n
}

// classifyContextTimeout inspects a failed query's upstream context and error on the cold path
// to distinguish upstream deadline exhaustion, local per-query timeout, and upstream cancellation.
func classifyContextTimeout(
	upstreamCtx context.Context,
	begin time.Time,
	err error,
) (source string, budget time.Duration, hasBudget bool) {
	if err == nil {
		return "", 0, false
	}

	isDeadline := errors.Is(err, context.DeadlineExceeded)
	isCanceled := errors.Is(err, context.Canceled)
	if !isDeadline && !isCanceled {
		return "", 0, false
	}

	var upstreamErr error
	if upstreamCtx != nil {
		upstreamErr = upstreamCtx.Err()
		if deadline, ok := upstreamCtx.Deadline(); ok {
			hasBudget = true
			if !begin.IsZero() {
				budget = max(deadline.Sub(begin), 0)
			}
		}
	}

	switch {
	case errors.Is(upstreamErr, context.Canceled):
		return TimeoutSourceUpstreamCanceled, budget, hasBudget
	case errors.Is(upstreamErr, context.DeadlineExceeded):
		return TimeoutSourceUpstreamDeadline, budget, hasBudget
	case isDeadline:
		return TimeoutSourceLocalQueryTimeout, budget, hasBudget
	case isCanceled:
		return TimeoutSourceUpstreamCanceled, budget, hasBudget
	default:
		return "", 0, false
	}
}
