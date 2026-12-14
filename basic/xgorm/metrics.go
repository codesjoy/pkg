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
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// MetricsReporter handles the lifecycle of OpenTelemetry metrics registration.
// It provides an idempotent Stop() method to unregister callbacks when closing the database.
type MetricsReporter struct {
	registered []metric.Registration
}

// Stop unregisters all metrics callbacks.
// Safe to call multiple times; subsequent calls after the first are no-ops.
func (mr *MetricsReporter) Stop(_ context.Context) error {
	regs := mr.registered
	mr.registered = nil

	var stopErr error
	for _, reg := range regs {
		if err := reg.Unregister(); err != nil {
			stopErr = errors.Join(stopErr, err)
		}
	}
	return stopErr
}

// RegisterConnectionPoolMetrics registers OpenTelemetry metrics for monitoring a database connection pool.
func RegisterConnectionPoolMetrics(
	meter metric.Meter,
	db gormDB,
	attrs []attribute.KeyValue,
) (*MetricsReporter, error) {
	if meter == nil {
		return nil, ErrNilMeter
	}
	if db == nil {
		return nil, ErrNilDatabase
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}

	openConnections, err := meter.Int64ObservableGauge(
		"db.sql.pool.open_connections",
		metric.WithDescription("Number of open connections to the database"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	inUseConnections, err := meter.Int64ObservableGauge(
		"db.sql.pool.in_use_connections",
		metric.WithDescription("Number of connections currently in use"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	idleConnections, err := meter.Int64ObservableGauge(
		"db.sql.pool.idle_connections",
		metric.WithDescription("Number of idle connections in the pool"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	waitCount, err := meter.Int64ObservableCounter(
		"db.sql.pool.wait_count",
		metric.WithDescription("Total number of times a connection wait was needed"),
		metric.WithUnit("{wait}"),
	)
	if err != nil {
		return nil, err
	}

	waitDuration, err := meter.Int64ObservableCounter(
		"db.sql.pool.wait_duration_ms",
		metric.WithDescription("Total time waited for new connections (milliseconds)"),
		metric.WithUnit("ms"),
	)
	if err != nil {
		return nil, err
	}

	maxIdleClosed, err := meter.Int64ObservableCounter(
		"db.sql.pool.max_idle_closed",
		metric.WithDescription("Total number of connections closed due to max idle limit"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	maxLifetimeClosed, err := meter.Int64ObservableCounter(
		"db.sql.pool.max_lifetime_closed",
		metric.WithDescription("Total number of connections closed due to max lifetime limit"),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	// Precompute ObserveOption slice once at registration time so scrape callbacks
	// allocate nothing and remain isolated from subsequent mutations of attrs.
	opts := buildObserveOptions(attrs)

	callback := func(_ context.Context, observer metric.Observer) error {
		observeDBStats(
			observer,
			sqlDB.Stats(),
			opts,
			openConnections,
			inUseConnections,
			idleConnections,
			waitCount,
			waitDuration,
			maxIdleClosed,
			maxLifetimeClosed,
		)
		return nil
	}

	reg, err := meter.RegisterCallback(
		callback,
		openConnections,
		inUseConnections,
		idleConnections,
		waitCount,
		waitDuration,
		maxIdleClosed,
		maxLifetimeClosed,
	)
	if err != nil {
		return nil, err
	}

	return &MetricsReporter{
		registered: []metric.Registration{reg},
	}, nil
}

// gormDB is a minimal interface to get *sql.DB from *gorm.DB.
type gormDB interface {
	DB() (*sql.DB, error)
}

// buildObserveOptions converts attribute key-value pairs into an immutable metric.ObserveOption slice.
func buildObserveOptions(attrs []attribute.KeyValue) []metric.ObserveOption {
	if len(attrs) == 0 {
		return nil
	}
	return []metric.ObserveOption{metric.WithAttributes(attrs...)}
}

// observeDBStats records current sql.DBStats values onto the provided instruments.
func observeDBStats(
	observer metric.Observer,
	stats sql.DBStats,
	opts []metric.ObserveOption,
	openConnections metric.Int64ObservableGauge,
	inUseConnections metric.Int64ObservableGauge,
	idleConnections metric.Int64ObservableGauge,
	waitCount metric.Int64ObservableCounter,
	waitDuration metric.Int64ObservableCounter,
	maxIdleClosed metric.Int64ObservableCounter,
	maxLifetimeClosed metric.Int64ObservableCounter,
) {
	observer.ObserveInt64(openConnections, int64(stats.OpenConnections), opts...)
	observer.ObserveInt64(inUseConnections, int64(stats.InUse), opts...)
	observer.ObserveInt64(idleConnections, int64(stats.Idle), opts...)

	observer.ObserveInt64(waitCount, stats.WaitCount, opts...)
	observer.ObserveInt64(waitDuration, stats.WaitDuration.Milliseconds(), opts...)
	observer.ObserveInt64(maxIdleClosed, stats.MaxIdleClosed, opts...)
	observer.ObserveInt64(maxLifetimeClosed, stats.MaxLifetimeClosed, opts...)
}
