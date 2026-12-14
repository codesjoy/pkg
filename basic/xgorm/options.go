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
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
	"gorm.io/plugin/dbresolver"
	"gorm.io/sharding"

	tracerplugin "github.com/codesjoy/pkg/basic/xgorm/plugin/tracer"
)

// Option is a function that configures a GORM instance.
// It follows the functional options pattern for flexible configuration.
type Option func(*Config)

// newDBResolverRule creates a dbResolverRule with a defensive copy of the datas slice
// to prevent accidental mutation of the caller's slice.
func newDBResolverRule(config dbresolver.Config, datas []any) dbResolverRule {
	return dbResolverRule{
		Config: config,
		Datas:  append([]any(nil), datas...),
	}
}

// WithLoggerConfig creates a GORM logger with the specified configuration.
// If WithSlogLogger was already applied, its custom *slog.Logger is preserved.
func WithLoggerConfig(
	level gormlogger.LogLevel,
	slowThreshold time.Duration,
	ignoreNotFound bool,
) Option {
	return func(cfg *Config) {
		var base *slog.Logger
		if cfg.Logger != nil {
			base = cfg.Logger.config.Logger
		}
		cfg.Logger = NewLogger(base, level, slowThreshold, ignoreNotFound)
	}
}

// WithSlogLogger sets a custom slog.Logger for the GORM logger.
// Passing nil safely falls back to slog.Default().
func WithSlogLogger(logger *slog.Logger) Option {
	return func(cfg *Config) {
		if logger == nil {
			logger = slog.Default()
		}
		if cfg.Logger == nil {
			cfg.Logger = NewLogger(logger, gormlogger.Info, 200*time.Millisecond, false)
			return
		}
		cfg.Logger.config.Logger = logger
	}
}

// WithMeter sets the OpenTelemetry meter for connection pool metrics.
func WithMeter(meter metric.Meter) Option {
	return func(cfg *Config) {
		cfg.Meter = meter
		cfg.EnableMetrics = true
	}
}

// WithTracer enables distributed tracing using OpenTelemetry, with optional tracer plugin options.
func WithTracer(tracer trace.Tracer, opts ...tracerplugin.Option) Option {
	copied := append([]tracerplugin.Option(nil), opts...)
	return func(cfg *Config) {
		cfg.Tracer = tracer
		cfg.EnableTracer = true
		cfg.tracerOptions = copied
	}
}

// WithQueryTimeout configures a shrink-only maximum execution timeout per SQL operation.
//
// When > 0, each SQL operation runs under min(upstream_deadline, now + timeout):
//   - If the incoming context already has a tighter deadline, it is reused directly with zero overhead.
//   - If the incoming context has no deadline or a looser deadline, a child timeout context is
//     derived for that single SQL operation, canceled immediately upon completion, and the
//     original context is restored so sequential operations share the remaining parent budget cleanly.
func WithQueryTimeout(timeout time.Duration) Option {
	return func(cfg *Config) {
		cfg.QueryTimeout = timeout
	}
}

// WithDryRun enables GORM's dry run mode.
// In dry run mode, SQL statements are not executed.
func WithDryRun(enable bool) Option {
	return func(cfg *Config) {
		cfg.DryRun = enable
	}
}

// WithSkipDefaultTransaction disables GORM's default transaction mode.
func WithSkipDefaultTransaction(enable bool) Option {
	return func(cfg *Config) {
		cfg.SkipDefaultTransaction = enable
	}
}

// WithMaxIdleConns sets the maximum number of idle connections in the pool.
func WithMaxIdleConns(n int) Option {
	return func(cfg *Config) {
		cfg.MaxIdleConns = n
	}
}

// WithMaxOpenConns sets the maximum number of open connections to the database.
func WithMaxOpenConns(n int) Option {
	return func(cfg *Config) {
		cfg.MaxOpenConns = n
	}
}

// WithConnMaxLifetime sets the maximum amount of time a connection may be reused.
// The value is in seconds. 0 means connections are reused forever.
func WithConnMaxLifetime(seconds int) Option {
	return func(cfg *Config) {
		cfg.ConnMaxLifetime = seconds
	}
}

// WithGormLogger allows passing a pre-configured Logger instance directly.
func WithGormLogger(logger *Logger) Option {
	return func(cfg *Config) {
		cfg.Logger = logger
	}
}

// WithGormConfig allows passing a custom GORM config mutator function.
func WithGormConfig(fn func(*gorm.Config)) Option {
	return func(cfg *Config) {
		if fn == nil {
			return
		}
		cfg.gormConfigMutators = append(cfg.gormConfigMutators, fn)
	}
}

// WithSharding enables table sharding for the specified tables.
//
// Note: When sharding is enabled, PrepareStmt mode is not supported.
func WithSharding(config sharding.Config, tables ...any) Option {
	return func(cfg *Config) {
		c := config
		cfg.ShardingConfig = &c
		cfg.ShardingTables = append([]any(nil), tables...)
	}
}

// WithDBResolver registers a dbresolver routing rule.
// Multiple calls are supported and will be registered in order.
func WithDBResolver(config dbresolver.Config, datas ...any) Option {
	return func(cfg *Config) {
		cfg.dbResolverRules = append(cfg.dbResolverRules, newDBResolverRule(config, datas))
	}
}

// WithDBResolverConnPool sets connection pool settings for all dbresolver pools.
// This option requires at least one WithDBResolver(...) rule.
func WithDBResolverConnPool(
	maxIdleConns int,
	maxOpenConns int,
	connMaxLifetime time.Duration,
	connMaxIdleTime time.Duration,
) Option {
	return func(cfg *Config) {
		cfg.dbResolverConnPool = &dbResolverConnPoolConfig{
			MaxIdleConns:    maxIdleConns,
			MaxOpenConns:    maxOpenConns,
			ConnMaxLifetime: connMaxLifetime,
			ConnMaxIdleTime: connMaxIdleTime,
		}
	}
}
