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

// Package tracer provides a GORM plugin for distributed tracing using OpenTelemetry.
//
// The tracer plugin creates OpenTelemetry client spans for each database operation,
// recording SQL queries, table names, operation types, affected rows, and timeout attribution.
package tracer

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

// Timeout attribution values recorded on db.timeout.source when a query fails due to context cancellation/deadline.
const (
	TimeoutSourceUpstreamDeadline  = "upstream_deadline"
	TimeoutSourceLocalQueryTimeout = "local_query_timeout"
	TimeoutSourceUpstreamCanceled  = "upstream_canceled"
)

type opMeta struct {
	name         string
	beforeName   string
	afterName    string
	baseSpanName string
	spanPrefix   string
	opAttr       attribute.KeyValue
	spanNames    sync.Map // map[string]string
}

func newOpMeta(op, suffix string) opMeta {
	return opMeta{
		name:         op,
		beforeName:   "tracer:before_" + suffix,
		afterName:    "tracer:after_" + suffix,
		baseSpanName: "gorm " + op,
		spanPrefix:   "gorm " + op + " ",
		opAttr:       attribute.String("db.operation", op),
	}
}

func (m *opMeta) spanName(table string) string {
	if table == "" {
		return m.baseSpanName
	}
	if len(table) > 128 {
		return m.spanPrefix + table
	}
	if cached, ok := m.spanNames.Load(table); ok {
		return cached.(string)
	}
	built := m.spanPrefix + table
	m.spanNames.Store(table, built)
	return built
}

var (
	opCreate = newOpMeta("CREATE", "create")
	opQuery  = newOpMeta("QUERY", "query")
	opUpdate = newOpMeta("UPDATE", "update")
	opDelete = newOpMeta("DELETE", "delete")
	opRaw    = newOpMeta("RAW", "raw")
	opRow    = newOpMeta("ROW", "row")

	clientSpanStartOpts = []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindClient)}
)

type spanStateKey struct{}

type spanContext struct {
	context.Context
	origCtx    context.Context
	begin      time.Time
	span       trace.Span
	startTable string
}

func (c *spanContext) Value(key any) any {
	if key == (spanStateKey{}) {
		return c
	}
	return c.Context.Value(key)
}

// Option configures a tracer Plugin.
type Option func(*Plugin)

// WithRecordNotFoundError controls whether gorm.ErrRecordNotFound sets the span status to codes.Error.
// By default (false), empty query results are treated as normal database responses rather than DB errors.
func WithRecordNotFoundError(enable bool) Option {
	return func(p *Plugin) {
		p.recordNotFoundError = enable
	}
}

// Plugin is the GORM OpenTelemetry tracer plugin.
type Plugin struct {
	tracer              trace.Tracer
	recordNotFoundError bool
	sysAttr             attribute.KeyValue
	hasSysAttr          bool
}

// New creates a new tracer plugin.
// If tracer is nil, a default tracer from the global provider is used.
func New(tracer trace.Tracer, opts ...Option) *Plugin {
	if tracer == nil {
		tracer = otel.Tracer("gorm")
	}
	p := &Plugin{
		tracer: tracer,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// Name returns the name of the plugin.
func (p *Plugin) Name() string {
	return "otel-tracer"
}

// Initialize registers before/after callbacks for each GORM operation type
// (create, query, update, delete, raw, row) and caches the normalized db.system attribute.
func (p *Plugin) Initialize(db *gorm.DB) error {
	p.sysAttr = attribute.String("db.system", dbSystem(db))
	p.hasSysAttr = true

	cb := db.Callback()
	hooks := [6]struct {
		meta   *opMeta
		before func(string, func(*gorm.DB)) error
		after  func(string, func(*gorm.DB)) error
	}{
		{
			&opCreate,
			cb.Create().Before("gorm:create").Register,
			cb.Create().After("gorm:create").Register,
		},
		{
			&opQuery,
			cb.Query().Before("gorm:query").Register,
			cb.Query().After("gorm:query").Register,
		},
		{
			&opUpdate,
			cb.Update().Before("gorm:update").Register,
			cb.Update().After("gorm:update").Register,
		},
		{
			&opDelete,
			cb.Delete().Before("gorm:delete").Register,
			cb.Delete().After("gorm:delete").Register,
		},
		{&opRaw, cb.Raw().Before("gorm:raw").Register, cb.Raw().After("gorm:raw").Register},
		{&opRow, cb.Row().Before("gorm:row").Register, cb.Row().After("gorm:row").Register},
	}

	for i := range hooks {
		meta := hooks[i].meta
		if err := hooks[i].before(meta.beforeName, func(tx *gorm.DB) {
			p.startSpan(tx, meta)
		}); err != nil {
			return err
		}
		if err := hooks[i].after(meta.afterName, func(tx *gorm.DB) {
			p.endSpan(tx, meta)
		}); err != nil {
			return err
		}
	}

	return nil
}

func (p *Plugin) startSpan(db *gorm.DB, meta *opMeta) {
	if db == nil || db.Statement == nil {
		return
	}

	origCtx := db.Statement.Context
	if origCtx == nil {
		origCtx = context.Background()
	}

	table := db.Statement.Table
	begin := time.Now()
	ctx, span := p.tracer.Start(origCtx, meta.spanName(table), clientSpanStartOpts...)
	if !span.IsRecording() && !span.SpanContext().IsValid() {
		return
	}

	db.Statement.Context = &spanContext{
		Context:    ctx,
		origCtx:    origCtx,
		begin:      begin,
		span:       span,
		startTable: table,
	}
}

func (p *Plugin) endSpan(db *gorm.DB, meta *opMeta) {
	if db == nil || db.Statement == nil || db.Statement.Context == nil {
		return
	}

	state, ok := db.Statement.Context.Value(spanStateKey{}).(*spanContext)
	if !ok || state == nil {
		return
	}

	// Restore the caller's pre-operation context immediately so ended spans do not
	// leak into downstream GORM callbacks (Preload, AfterQuery) or reused statements.
	db.Statement.Context = state.origCtx

	span := state.span
	if span.IsRecording() {
		if db.Statement.Table != "" && db.Statement.Table != state.startTable {
			span.SetName(meta.spanName(db.Statement.Table))
		}
		p.recordSpanOutcome(db, meta, state, span)
	}

	span.End()
}

func (p *Plugin) recordSpanOutcome(
	db *gorm.DB,
	meta *opMeta,
	state *spanContext,
	span trace.Span,
) {
	var attrs [8]attribute.KeyValue
	n := p.fillAttributes(&attrs, db, meta)

	err := db.Error
	if err != nil && (p.recordNotFoundError || !errors.Is(err, gorm.ErrRecordNotFound)) {
		errMsg := err.Error()
		span.SetStatus(codes.Error, errMsg)
		attrs[n] = attribute.String("db.error", errMsg)
		n++
		source, budgetMs, hasBudget := classifyTimeout(state.origCtx, state.begin, err)
		if source != "" {
			attrs[n] = attribute.String("db.timeout.source", source)
			n++
			if hasBudget {
				attrs[n] = attribute.Int64("db.context.budget_ms", budgetMs)
				n++
			}
		}
	} else {
		span.SetStatus(codes.Ok, "")
	}

	span.SetAttributes(attrs[:n]...)
}

func (p *Plugin) fillAttributes(
	dst *[8]attribute.KeyValue,
	db *gorm.DB,
	meta *opMeta,
) int {
	n := 0
	dst[n] = meta.opAttr
	n++
	if p.hasSysAttr {
		dst[n] = p.sysAttr
	} else {
		dst[n] = attribute.String("db.system", dbSystem(db))
	}
	n++

	if db.Statement.Table != "" {
		dst[n] = attribute.String("db.sql.table", db.Statement.Table)
		n++
	}
	if sql := db.Statement.SQL.String(); sql != "" {
		dst[n] = attribute.String("db.statement", sql)
		n++
	}
	if db.RowsAffected >= 0 {
		dst[n] = attribute.Int64("db.rows_affected", db.RowsAffected)
		n++
	}
	return n
}

func classifyTimeout(
	upstreamCtx context.Context,
	begin time.Time,
	err error,
) (source string, budgetMs int64, hasBudget bool) {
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
				budgetMs = max(deadline.Sub(begin), 0).Milliseconds()
			}
		}
	}

	switch {
	case errors.Is(upstreamErr, context.Canceled):
		return TimeoutSourceUpstreamCanceled, budgetMs, hasBudget
	case errors.Is(upstreamErr, context.DeadlineExceeded):
		return TimeoutSourceUpstreamDeadline, budgetMs, hasBudget
	case isDeadline:
		return TimeoutSourceLocalQueryTimeout, budgetMs, hasBudget
	case isCanceled:
		return TimeoutSourceUpstreamCanceled, budgetMs, hasBudget
	default:
		return "", 0, false
	}
}

// dbSystem maps the GORM dialector name to an OpenTelemetry database system identifier.
func dbSystem(db *gorm.DB) string {
	if db == nil || db.Config == nil || db.Dialector == nil {
		return "unknown_sql"
	}
	dialectorName := strings.TrimSpace(db.Name())
	if dialectorName == "" {
		return "unknown_sql"
	}

	switch strings.ToLower(dialectorName) {
	case "sqlite", "sqlite3":
		return "sqlite"
	case "postgres", "postgresql", "pgx":
		return "postgresql"
	case "mysql", "mariadb":
		return "mysql"
	case "sqlserver", "mssql":
		return "mssql"
	default:
		return strings.ToLower(dialectorName)
	}
}

func buildSpanName(operation, table string) string {
	if table != "" {
		return "gorm " + operation + " " + table
	}
	return "gorm " + operation
}
