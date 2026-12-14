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
	"database/sql"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
	"gorm.io/plugin/dbresolver"
	"gorm.io/sharding"

	tracerplugin "github.com/codesjoy/pkg/basic/xgorm/plugin/tracer"
)

// dbResolverRule pairs a dbresolver.Config with the datasources it applies to.
type dbResolverRule struct {
	Config dbresolver.Config
	Datas  []any
}

// dbResolverConnPoolConfig holds connection pool settings for dbresolver pools.
type dbResolverConnPoolConfig struct {
	MaxIdleConns    int
	MaxOpenConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
}

// Config holds configuration for creating a new GORM instance.
type Config struct {
	// Logger is the GORM logger implementing gorm/logger.Interface.
	Logger *Logger

	// Tracer is the OpenTelemetry tracer for distributed tracing.
	Tracer trace.Tracer
	// EnableTracer enables the tracer plugin.
	EnableTracer  bool
	tracerOptions []tracerplugin.Option

	// Meter is the OpenTelemetry meter for metrics collection.
	Meter metric.Meter
	// EnableMetrics enables connection pool metrics.
	EnableMetrics bool

	// QueryTimeout caps each individual SQL execution via min(upstream_deadline, now + QueryTimeout).
	// 0 disables local per-query shrinking and relies solely on the caller's context deadline.
	QueryTimeout time.Duration

	// DryRun enables SQL dry run mode (no execution).
	DryRun bool
	// SkipDefaultTransaction skips GORM's default transaction mode.
	SkipDefaultTransaction bool

	// Database connection pool settings.
	MaxIdleConns    int // Maximum number of idle connections.
	MaxOpenConns    int // Maximum number of open connections.
	ConnMaxLifetime int // Maximum connection lifetime in seconds.

	// ShardingConfig is the table sharding rule.
	ShardingConfig *sharding.Config
	// ShardingTables are tables/models that use ShardingConfig.
	ShardingTables []any

	// dbResolverRules stores dbresolver register rules in order.
	dbResolverRules []dbResolverRule
	// dbResolverConnPool applies connection pool settings to resolver pools.
	dbResolverConnPool *dbResolverConnPoolConfig

	// gormConfigMutators are applied after building the default gorm.Config.
	gormConfigMutators []func(*gorm.Config)
}

// DefaultConfig returns a configuration with sensible defaults:
// silent logging, connection pool of [10 idle, 100 open, 1h lifetime], and all extras disabled.
func DefaultConfig() *Config {
	return &Config{
		Logger:          NewLogger(nil, gormlogger.Silent, 200*time.Millisecond, false),
		MaxIdleConns:    10,
		MaxOpenConns:    100,
		ConnMaxLifetime: 3600, // 1 hour
	}
}

// New creates a new GORM instance with the given dialector and options.
func New(dialector gorm.Dialector, opts ...Option) (*gorm.DB, error) {
	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	gormConfig := buildGORMConfig(cfg)
	if err := validateConfigCompatibility(cfg, gormConfig); err != nil {
		return nil, err
	}

	db, cleanup, err := openConfiguredDB(dialector, gormConfig, cfg)
	if err != nil {
		return nil, err
	}

	// Register routing plugins (sharding before dbresolver) prior to instrumentation.
	if err := registerSharding(db, cfg); err != nil {
		cleanup()
		return nil, err
	}
	if err := registerDBResolver(db, cfg); err != nil {
		cleanup()
		return nil, err
	}

	// Register metrics, tracing, and LIFO inner per-query timeout protection.
	if err := registerMetrics(db, cfg); err != nil {
		cleanup()
		return nil, err
	}
	if err := registerTracer(db, cfg); err != nil {
		cleanup()
		return nil, err
	}
	if err := registerQueryTimeout(db, cfg); err != nil {
		cleanup()
		return nil, err
	}

	return db, nil
}

// MustNew is like New but panics on error.
func MustNew(dialector gorm.Dialector, opts ...Option) *gorm.DB {
	db, err := New(dialector, opts...)
	if err != nil {
		panic(err)
	}
	return db
}

// CloseMetrics unregisters the OpenTelemetry metrics callback.
// Should be called when closing the database to clean up resources.
func CloseMetrics(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	if reporter, ok := db.InstanceGet("otel_metrics_reporter"); ok {
		if mr, ok := reporter.(*MetricsReporter); ok {
			return mr.Stop(context.Background())
		}
	}
	return nil
}

func openConfiguredDB(
	dialector gorm.Dialector,
	gormConfig *gorm.Config,
	cfg *Config,
) (*gorm.DB, func(), error) {
	db, err := gorm.Open(dialector, gormConfig)
	if err != nil {
		return nil, nil, err
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, nil, err
	}
	configureConnectionPool(sqlDB, cfg)

	cleanup := func() {
		_ = CloseMetrics(db)
		_ = sqlDB.Close()
	}
	return db, cleanup, nil
}

func buildGORMConfig(cfg *Config) *gorm.Config {
	gormConfig := &gorm.Config{
		DryRun:                 cfg.DryRun,
		SkipDefaultTransaction: cfg.SkipDefaultTransaction,
		Logger:                 cfg.Logger,
	}
	for _, mutate := range cfg.gormConfigMutators {
		mutate(gormConfig)
	}
	return gormConfig
}

func validateConfigCompatibility(cfg *Config, gormConfig *gorm.Config) error {
	if cfg.QueryTimeout < 0 {
		return ErrInvalidQueryTimeout
	}
	if cfg.ShardingConfig != nil {
		if len(cfg.ShardingTables) == 0 {
			return ErrShardingTablesRequired
		}
		if gormConfig.PrepareStmt {
			return ErrShardingPrepareStmtUnsupported
		}
	}
	if cfg.dbResolverConnPool != nil && len(cfg.dbResolverRules) == 0 {
		return ErrDBResolverNotConfigured
	}
	return nil
}

func configureConnectionPool(sqlDB *sql.DB, cfg *Config) {
	sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
	if cfg.ConnMaxLifetime > 0 {
		sqlDB.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime) * time.Second)
	}
}

func registerSharding(db *gorm.DB, cfg *Config) error {
	if cfg.ShardingConfig == nil {
		return nil
	}
	plugin := sharding.Register(*cfg.ShardingConfig, cfg.ShardingTables...)
	return db.Use(plugin)
}

func registerDBResolver(db *gorm.DB, cfg *Config) error {
	if len(cfg.dbResolverRules) == 0 {
		return nil
	}

	resolver := buildDBResolver(cfg.dbResolverRules)
	if cfg.dbResolverConnPool != nil {
		resolver = resolver.
			SetMaxIdleConns(cfg.dbResolverConnPool.MaxIdleConns).
			SetMaxOpenConns(cfg.dbResolverConnPool.MaxOpenConns).
			SetConnMaxLifetime(cfg.dbResolverConnPool.ConnMaxLifetime).
			SetConnMaxIdleTime(cfg.dbResolverConnPool.ConnMaxIdleTime)
	}
	return db.Use(resolver)
}

func buildDBResolver(rules []dbResolverRule) *dbresolver.DBResolver {
	first := rules[0]
	resolver := dbresolver.Register(first.Config, first.Datas...)
	for _, rule := range rules[1:] {
		resolver = resolver.Register(rule.Config, rule.Datas...)
	}
	return resolver
}

func registerMetrics(db *gorm.DB, cfg *Config) error {
	if !cfg.EnableMetrics {
		return nil
	}
	if cfg.Meter == nil {
		return ErrNilMeter
	}

	reporter, err := RegisterConnectionPoolMetrics(cfg.Meter, db, nil)
	if err != nil {
		return err
	}
	db.InstanceSet("otel_metrics_reporter", reporter)
	return nil
}

func registerTracer(db *gorm.DB, cfg *Config) error {
	if !cfg.EnableTracer || cfg.Tracer == nil {
		return nil
	}
	return db.Use(tracerplugin.New(cfg.Tracer, cfg.tracerOptions...))
}

func registerQueryTimeout(db *gorm.DB, cfg *Config) error {
	if cfg.QueryTimeout <= 0 {
		return nil
	}
	return db.Use(newQueryTimeoutPlugin(cfg.QueryTimeout))
}
