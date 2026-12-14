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
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func TestNewLogger(t *testing.T) {
	baseLogger := slog.Default()
	logger := NewLogger(baseLogger, gormlogger.Info, 200*time.Millisecond, false)

	require.NotNil(t, logger)
	assert.Same(t, baseLogger, logger.config.Logger)
	assert.Equal(t, gormlogger.Info, logger.config.LogLevel)
	assert.Equal(t, 200*time.Millisecond, logger.config.SlowThreshold)
	assert.False(t, logger.config.IgnoreRecordNotFoundError)
}

func TestNewLogger_NilLogger(t *testing.T) {
	logger := NewLogger(nil, gormlogger.Warn, 100*time.Millisecond, true)

	require.NotNil(t, logger)
	assert.NotNil(t, logger.config.Logger)
}

func TestLogger_LogMode(t *testing.T) {
	baseLogger := slog.Default()
	logger := NewLogger(baseLogger, gormlogger.Info, 200*time.Millisecond, false)

	silentLogger := logger.LogMode(gormlogger.Silent)

	require.NotNil(t, silentLogger)
	assert.NotSame(t, logger, silentLogger)
	assert.Equal(t, gormlogger.Info, logger.config.LogLevel)

	newLogger, ok := silentLogger.(*Logger)
	require.True(t, ok, "LogMode should return *Logger type")
	assert.Equal(t, gormlogger.Silent, newLogger.config.LogLevel)
	assert.Equal(t, logger.config.SlowThreshold, newLogger.config.SlowThreshold)
	assert.Equal(
		t,
		logger.config.IgnoreRecordNotFoundError,
		newLogger.config.IgnoreRecordNotFoundError,
	)
	assert.Same(t, logger.config.Logger, newLogger.config.Logger)
}

func TestLogger_LogMode_Chaining(t *testing.T) {
	baseLogger := slog.Default()
	logger := NewLogger(baseLogger, gormlogger.Info, 200*time.Millisecond, false)

	errorLogger := logger.LogMode(gormlogger.Error)
	silentLogger := errorLogger.LogMode(gormlogger.Silent)
	warnLogger := silentLogger.LogMode(gormlogger.Warn)

	require.NotNil(t, warnLogger)
	newLogger, ok := warnLogger.(*Logger)
	require.True(t, ok)
	assert.Equal(t, gormlogger.Warn, newLogger.config.LogLevel)
	assert.Equal(t, gormlogger.Info, logger.config.LogLevel)
}

func TestLogger_LogMode_ThreadSafety(t *testing.T) {
	baseLogger := slog.Default()
	logger := NewLogger(baseLogger, gormlogger.Info, 200*time.Millisecond, false)

	done := make(chan bool, 100)
	for i := 0; i < 100; i++ {
		go func() {
			logger.LogMode(gormlogger.Error)
			done <- true
		}()
	}

	for i := 0; i < 100; i++ {
		<-done
	}

	assert.Equal(t, gormlogger.Info, logger.config.LogLevel)
}

func TestLogger_InfoWarnError(t *testing.T) {
	var logs []string
	logHandler := &testLogHandler{
		logFunc: func(_ context.Context, _ slog.Level, msg string, _ ...slog.Attr) {
			logs = append(logs, msg)
		},
	}

	baseLogger := slog.New(logHandler)
	infoLogger := NewLogger(baseLogger, gormlogger.Info, 200*time.Millisecond, false)
	infoLogger.Info(context.TODO(), "info msg", "key", "value")
	infoLogger.Warn(context.Background(), "warn msg")
	infoLogger.Error(context.Background(), "error msg")
	assert.Equal(t, []string{"info msg", "warn msg", "error msg"}, logs)

	logs = nil
	warnLogger := NewLogger(baseLogger, gormlogger.Warn, 200*time.Millisecond, false)
	warnLogger.Info(context.Background(), "suppressed info")
	assert.Empty(t, logs)
}

func TestLogger_Trace(t *testing.T) {
	type testCase struct {
		name             string
		logLevel         gormlogger.LogLevel
		slowThreshold    time.Duration
		elapsed          time.Duration
		err              error
		handlerDisabled  bool
		expectedLog      bool
		expectedFCCalled bool
		expectedLevel    slog.Level
		expectedContains string
	}

	tests := []testCase{
		{
			name:             "silent mode skips fc",
			logLevel:         gormlogger.Silent,
			slowThreshold:    200 * time.Millisecond,
			elapsed:          100 * time.Millisecond,
			expectedLog:      false,
			expectedFCCalled: false,
		},
		{
			name:             "warn mode fast query skips fc",
			logLevel:         gormlogger.Warn,
			slowThreshold:    200 * time.Millisecond,
			elapsed:          10 * time.Millisecond,
			expectedLog:      false,
			expectedFCCalled: false,
		},
		{
			name:             "error mode normal query skips fc",
			logLevel:         gormlogger.Error,
			slowThreshold:    200 * time.Millisecond,
			elapsed:          500 * time.Millisecond,
			expectedLog:      false,
			expectedFCCalled: false,
		},
		{
			name:             "disabled slog handler skips fc",
			logLevel:         gormlogger.Info,
			slowThreshold:    200 * time.Millisecond,
			elapsed:          10 * time.Millisecond,
			handlerDisabled:  true,
			expectedLog:      false,
			expectedFCCalled: false,
		},
		{
			name:             "info mode normal query",
			logLevel:         gormlogger.Info,
			slowThreshold:    200 * time.Millisecond,
			elapsed:          100 * time.Millisecond,
			expectedLog:      true,
			expectedFCCalled: true,
			expectedLevel:    slog.LevelInfo,
			expectedContains: "sql query",
		},
		{
			name:             "warn mode slow query",
			logLevel:         gormlogger.Warn,
			slowThreshold:    100 * time.Millisecond,
			elapsed:          200 * time.Millisecond,
			expectedLog:      true,
			expectedFCCalled: true,
			expectedLevel:    slog.LevelWarn,
			expectedContains: "slow sql query",
		},
		{
			name:             "error mode query error",
			logLevel:         gormlogger.Error,
			slowThreshold:    200 * time.Millisecond,
			elapsed:          100 * time.Millisecond,
			err:              errors.New("database error"),
			expectedLog:      true,
			expectedFCCalled: true,
			expectedLevel:    slog.LevelError,
			expectedContains: "sql query failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var loggedLevel slog.Level
			var loggedMsg string
			fcCalls := 0
			logHandler := &testLogHandler{
				disabled: tt.handlerDisabled,
				logFunc: func(_ context.Context, level slog.Level, msg string, _ ...slog.Attr) {
					loggedLevel = level
					loggedMsg = msg
				},
			}

			baseLogger := slog.New(logHandler)
			logger := NewLogger(baseLogger, tt.logLevel, tt.slowThreshold, false)
			begin := time.Now().Add(-tt.elapsed)

			logger.Trace(context.Background(), begin, func() (string, int64) {
				fcCalls++
				return "SELECT * FROM users", 10
			}, tt.err)

			if tt.expectedFCCalled {
				assert.Equal(t, 1, fcCalls)
			} else {
				assert.Equal(t, 0, fcCalls, "fc closure must not run when trace is suppressed")
			}

			if tt.expectedLog {
				assert.Equal(t, tt.expectedLevel, loggedLevel)
				assert.Contains(t, loggedMsg, tt.expectedContains)
			} else {
				assert.Empty(t, loggedMsg)
			}
		})
	}
}

func TestLogger_Trace_IgnoreRecordNotFound(t *testing.T) {
	fcCalls := 0
	var loggedMsg string
	logHandler := &testLogHandler{
		logFunc: func(_ context.Context, _ slog.Level, msg string, _ ...slog.Attr) {
			loggedMsg = msg
		},
	}

	logger := NewLogger(slog.New(logHandler), gormlogger.Error, 200*time.Millisecond, true)
	logger.Trace(context.Background(), time.Now(), func() (string, int64) {
		fcCalls++
		return "SELECT * FROM users WHERE id = ?", 0
	}, gorm.ErrRecordNotFound)

	assert.Empty(t, loggedMsg)
	assert.Equal(t, 0, fcCalls)
}

func TestLogger_Trace_TimeoutAttribution(t *testing.T) {
	t.Run("upstream deadline budget exhausted", func(t *testing.T) {
		attrs := make(map[string]slog.Value)
		handler := &testLogHandler{
			logFunc: func(_ context.Context, _ slog.Level, _ string, got ...slog.Attr) {
				for _, a := range got {
					attrs[a.Key] = a.Value
				}
			},
		}
		logger := NewLogger(slog.New(handler), gormlogger.Error, 200*time.Millisecond, false)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()
		begin := time.Now()
		<-ctx.Done()

		logger.Trace(ctx, begin, func() (string, int64) {
			return "SELECT * FROM orders WHERE id = ?", 0
		}, ctx.Err())

		assert.Equal(t, TimeoutSourceUpstreamDeadline, attrs["timeout_source"].String())
		budgetAttr, hasBudget := attrs["ctx_budget"]
		require.True(t, hasBudget)
		assert.InDelta(t, 15*time.Millisecond, budgetAttr.Duration(), float64(10*time.Millisecond))
	})

	t.Run("local query timeout while upstream still has budget", func(t *testing.T) {
		attrs := make(map[string]slog.Value)
		handler := &testLogHandler{
			logFunc: func(_ context.Context, _ slog.Level, _ string, got ...slog.Attr) {
				for _, a := range got {
					attrs[a.Key] = a.Value
				}
			},
		}
		logger := NewLogger(slog.New(handler), gormlogger.Error, 200*time.Millisecond, false)

		upstreamCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		begin := time.Now()

		logger.Trace(upstreamCtx, begin, func() (string, int64) {
			return "SELECT pg_sleep(5)", 0
		}, context.DeadlineExceeded)

		assert.Equal(t, TimeoutSourceLocalQueryTimeout, attrs["timeout_source"].String())
		assert.Greater(t, attrs["ctx_budget"].Duration(), 5*time.Second)
	})

	t.Run("upstream canceled", func(t *testing.T) {
		attrs := make(map[string]slog.Value)
		handler := &testLogHandler{
			logFunc: func(_ context.Context, _ slog.Level, _ string, got ...slog.Attr) {
				for _, a := range got {
					attrs[a.Key] = a.Value
				}
			},
		}
		logger := NewLogger(slog.New(handler), gormlogger.Error, 200*time.Millisecond, false)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		logger.Trace(ctx, time.Now(), func() (string, int64) {
			return "SELECT 1", 0
		}, ctx.Err())

		assert.Equal(t, TimeoutSourceUpstreamCanceled, attrs["timeout_source"].String())
		_, hasBudget := attrs["ctx_budget"]
		assert.False(t, hasBudget)
	})
}

func TestLogger_GetConfigReturnsCopy(t *testing.T) {
	baseLogger := slog.Default()
	logger := NewLogger(baseLogger, gormlogger.Warn, 150*time.Millisecond, true)

	config := logger.GetConfig()
	require.NotNil(t, config)
	assert.Same(t, baseLogger, config.Logger)
	assert.Equal(t, gormlogger.Warn, config.LogLevel)
	assert.Equal(t, 150*time.Millisecond, config.SlowThreshold)
	assert.True(t, config.IgnoreRecordNotFoundError)

	// Mutating the returned copy must not alter the Logger's internal configuration.
	config.LogLevel = gormlogger.Silent
	assert.Equal(t, gormlogger.Warn, logger.GetConfig().LogLevel)
}

func BenchmarkLogger_Trace(b *testing.B) {
	baseLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	logger := NewLogger(baseLogger, gormlogger.Info, time.Hour, false)
	ctx := context.Background()
	begin := time.Now()
	fc := func() (string, int64) {
		return "SELECT * FROM users WHERE id = ?", 1
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Trace(ctx, begin, fc, nil)
	}
}

func BenchmarkLogger_Trace_WarnFastQuery(b *testing.B) {
	baseLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	logger := NewLogger(baseLogger, gormlogger.Warn, 200*time.Millisecond, true)
	ctx := context.Background()
	fc := func() (string, int64) {
		return "SELECT * FROM users WHERE id = 1", 1
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Trace(ctx, time.Now(), fc, nil)
	}
}

func BenchmarkLogger_Trace_Silent(b *testing.B) {
	baseLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	logger := NewLogger(baseLogger, gormlogger.Silent, 200*time.Millisecond, true)
	ctx := context.Background()
	fc := func() (string, int64) {
		return "SELECT * FROM users WHERE id = 1", 1
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Trace(ctx, time.Now(), fc, nil)
	}
}

type testLogHandler struct {
	disabled bool
	logFunc  func(ctx context.Context, level slog.Level, msg string, attrs ...slog.Attr)
}

func (h *testLogHandler) Enabled(_ context.Context, _ slog.Level) bool {
	return !h.disabled
}

func (h *testLogHandler) Handle(ctx context.Context, r slog.Record) error {
	var attrs []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		return true
	})
	h.logFunc(ctx, r.Level, r.Message, attrs...)
	return nil
}

func (h *testLogHandler) WithAttrs(_ []slog.Attr) slog.Handler {
	return h
}

func (h *testLogHandler) WithGroup(_ string) slog.Handler {
	return h
}
