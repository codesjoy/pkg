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

package tracer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

type TracerTestUser struct {
	ID   uint `gorm:"primaryKey"`
	Name string
}

func TestNew(t *testing.T) {
	plugin := New(nil)
	assert.NotNil(t, plugin)
	assert.NotNil(t, plugin.tracer)
	assert.False(t, plugin.recordNotFoundError)

	pluginWithOpt := New(nil, nil, WithRecordNotFoundError(true))
	assert.True(t, pluginWithOpt.recordNotFoundError)
}

func TestNew_WithTracer(t *testing.T) {
	mockTracer := noop.NewTracerProvider().Tracer("test")
	plugin := New(mockTracer)

	assert.NotNil(t, plugin)
	assert.Equal(t, mockTracer, plugin.tracer)
}

func TestPlugin_Name(t *testing.T) {
	plugin := New(nil)
	assert.Equal(t, "otel-tracer", plugin.Name())
}

func TestPlugin_Tracing_CapturesSQLRowsAndRestoresContext(t *testing.T) {
	provider, recorder := newTracerProvider()
	defer func() { _ = provider.Shutdown(context.Background()) }()

	tr := provider.Tracer("test")
	plugin := New(tr)

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(plugin))
	require.NoError(t, db.AutoMigrate(&TracerTestUser{}))

	parentCtx, parentSpan := tr.Start(context.Background(), "rpc.GetUser")
	defer parentSpan.End()

	user := TracerTestUser{Name: "Alice"}
	tx := db.WithContext(parentCtx).Create(&user)
	require.NoError(t, tx.Error)
	// Context on statement must be restored to parentCtx rather than holding the ended DB span.
	assert.Equal(
		t,
		parentSpan.SpanContext().SpanID(),
		trace.SpanFromContext(tx.Statement.Context).SpanContext().SpanID(),
	)

	var found TracerTestUser
	require.NoError(t, db.WithContext(parentCtx).First(&found, user.ID).Error)
	require.NoError(t, db.WithContext(parentCtx).Model(&user).Update("Name", "Updated").Error)
	require.NoError(t, db.WithContext(parentCtx).Delete(&user).Error)

	ended := recorder.Ended()

	createSpan := findSpanByName(ended, "gorm CREATE tracer_test_users")
	require.NotNil(t, createSpan)
	assert.Equal(t, codes.Ok, createSpan.Status().Code)
	assert.Equal(t, parentSpan.SpanContext().SpanID(), createSpan.Parent().SpanID())
	assert.Contains(t, attrString(createSpan, "db.statement"), "INSERT INTO")
	assert.Equal(t, int64(1), attrInt64(createSpan, "db.rows_affected"))

	querySpan := findSpanByName(ended, "gorm QUERY tracer_test_users")
	require.NotNil(t, querySpan)
	assert.Contains(t, attrString(querySpan, "db.statement"), "SELECT")
	assert.Equal(t, int64(1), attrInt64(querySpan, "db.rows_affected"))

	updateSpan := findSpanByName(ended, "gorm UPDATE tracer_test_users")
	require.NotNil(t, updateSpan)
	assert.Contains(t, attrString(updateSpan, "db.statement"), "UPDATE")
	assert.Equal(t, int64(1), attrInt64(updateSpan, "db.rows_affected"))

	deleteSpan := findSpanByName(ended, "gorm DELETE tracer_test_users")
	require.NotNil(t, deleteSpan)
	assert.Contains(t, attrString(deleteSpan, "db.statement"), "DELETE")
	assert.Equal(t, int64(1), attrInt64(deleteSpan, "db.rows_affected"))
}

func TestPlugin_RecordNotFoundPolicy(t *testing.T) {
	t.Run("default ignores ErrRecordNotFound as span error", func(t *testing.T) {
		provider, recorder := newTracerProvider()
		defer func() { _ = provider.Shutdown(context.Background()) }()

		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.Use(New(provider.Tracer("test"))))
		require.NoError(t, db.AutoMigrate(&TracerTestUser{}))

		var missing TracerTestUser
		err = db.First(&missing, 999).Error
		require.ErrorIs(t, err, gorm.ErrRecordNotFound)

		span := findSpanByName(recorder.Ended(), "gorm QUERY tracer_test_users")
		require.NotNil(t, span)
		assert.Equal(t, codes.Ok, span.Status().Code)
		assert.Empty(t, attrString(span, "db.error"))
		assert.Equal(t, int64(0), attrInt64(span, "db.rows_affected"))
		assert.Contains(t, attrString(span, "db.statement"), "SELECT")
	})

	t.Run("WithRecordNotFoundError marks ErrRecordNotFound as codes.Error", func(t *testing.T) {
		provider, recorder := newTracerProvider()
		defer func() { _ = provider.Shutdown(context.Background()) }()

		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.Use(New(provider.Tracer("test"), WithRecordNotFoundError(true))))
		require.NoError(t, db.AutoMigrate(&TracerTestUser{}))

		var missing TracerTestUser
		err = db.First(&missing, 999).Error
		require.ErrorIs(t, err, gorm.ErrRecordNotFound)

		span := findSpanByName(recorder.Ended(), "gorm QUERY tracer_test_users")
		require.NotNil(t, span)
		assert.Equal(t, codes.Error, span.Status().Code)
		assert.Equal(t, gorm.ErrRecordNotFound.Error(), attrString(span, "db.error"))
	})
}

func TestPlugin_EndSpanRecordsErrorAndTimeoutAttribution(t *testing.T) {
	t.Run("regular database error", func(t *testing.T) {
		provider, recorder := newTracerProvider()
		defer func() { _ = provider.Shutdown(context.Background()) }()

		plugin := New(provider.Tracer("test"))
		db := &gorm.DB{
			Config: &gorm.Config{Dialector: stubDialector{name: "sqlite"}},
			Statement: &gorm.Statement{
				Table:   "users",
				Context: context.Background(),
			},
			Error: errors.New("delete failed"),
		}
		db.Statement.SQL.WriteString("DELETE FROM users WHERE id = ?")

		plugin.startSpan(db, &opDelete)
		plugin.endSpan(db, &opDelete)

		span := findSpanByName(recorder.Ended(), "gorm DELETE users")
		require.NotNil(t, span)
		assert.Equal(t, codes.Error, span.Status().Code)
		assert.Equal(t, "delete failed", span.Status().Description)
		assert.Equal(t, "delete failed", attrString(span, "db.error"))
		assert.Empty(t, attrString(span, "db.timeout.source"))
	})

	t.Run("upstream deadline exhausted", func(t *testing.T) {
		provider, recorder := newTracerProvider()
		defer func() { _ = provider.Shutdown(context.Background()) }()

		plugin := New(provider.Tracer("test"))
		upstreamCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		db := &gorm.DB{
			Config: &gorm.Config{Dialector: stubDialector{name: "postgres"}},
			Statement: &gorm.Statement{
				Table:   "orders",
				Context: upstreamCtx,
			},
		}
		plugin.startSpan(db, &opQuery)
		<-upstreamCtx.Done()
		db.Error = upstreamCtx.Err()
		plugin.endSpan(db, &opQuery)

		span := findSpanByName(recorder.Ended(), "gorm QUERY orders")
		require.NotNil(t, span)
		assert.Equal(t, codes.Error, span.Status().Code)
		assert.Equal(t, TimeoutSourceUpstreamDeadline, attrString(span, "db.timeout.source"))
		assert.LessOrEqual(t, attrInt64(span, "db.context.budget_ms"), int64(25))
	})

	t.Run("local query timeout while upstream still valid", func(t *testing.T) {
		provider, recorder := newTracerProvider()
		defer func() { _ = provider.Shutdown(context.Background()) }()

		plugin := New(provider.Tracer("test"))
		upstreamCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		db := &gorm.DB{
			Config: &gorm.Config{Dialector: stubDialector{name: "postgres"}},
			Statement: &gorm.Statement{
				Table:   "orders",
				Context: upstreamCtx,
			},
		}
		plugin.startSpan(db, &opQuery)
		db.Error = context.DeadlineExceeded
		plugin.endSpan(db, &opQuery)

		span := findSpanByName(recorder.Ended(), "gorm QUERY orders")
		require.NotNil(t, span)
		assert.Equal(t, codes.Error, span.Status().Code)
		assert.Equal(t, TimeoutSourceLocalQueryTimeout, attrString(span, "db.timeout.source"))
		assert.Greater(t, attrInt64(span, "db.context.budget_ms"), int64(5000))
	})

	t.Run("upstream canceled", func(t *testing.T) {
		provider, recorder := newTracerProvider()
		defer func() { _ = provider.Shutdown(context.Background()) }()

		plugin := New(provider.Tracer("test"))
		upstreamCtx, cancel := context.WithCancel(context.Background())

		db := &gorm.DB{
			Config: &gorm.Config{Dialector: stubDialector{name: "mysql"}},
			Statement: &gorm.Statement{
				Table:   "orders",
				Context: upstreamCtx,
			},
		}
		plugin.startSpan(db, &opQuery)
		cancel()
		db.Error = upstreamCtx.Err()
		plugin.endSpan(db, &opQuery)

		span := findSpanByName(recorder.Ended(), "gorm QUERY orders")
		require.NotNil(t, span)
		assert.Equal(t, TimeoutSourceUpstreamCanceled, attrString(span, "db.timeout.source"))
	})
}

func TestPlugin_RawAndRowQueries(t *testing.T) {
	provider, recorder := newTracerProvider()
	defer func() { _ = provider.Shutdown(context.Background()) }()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(New(provider.Tracer("test"))))
	require.NoError(t, db.AutoMigrate(&TracerTestUser{}))

	require.NoError(t, db.Create(&TracerTestUser{Name: "Test"}).Error)
	require.NoError(t, db.Exec("SELECT 1").Error)

	var count int64
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM tracer_test_users").Scan(&count).Error)
	assert.Equal(t, int64(1), count)

	assert.NotNil(t, findSpanByName(recorder.Ended(), "gorm RAW"))
	assert.NotNil(t, findSpanByName(recorder.Ended(), "gorm ROW"))
}

func TestPlugin_BuildSpanName(t *testing.T) {
	assert.Equal(t, "gorm CREATE users", buildSpanName("CREATE", "users"))
	assert.Equal(t, "gorm QUERY", buildSpanName("QUERY", ""))
}

func TestDBSystem(t *testing.T) {
	tests := []struct {
		name      string
		dialector string
		want      string
	}{
		{name: "sqlite", dialector: "sqlite", want: "sqlite"},
		{name: "postgres", dialector: "postgres", want: "postgresql"},
		{name: "postgresql", dialector: "postgresql", want: "postgresql"},
		{name: "mysql", dialector: "mysql", want: "mysql"},
		{name: "sqlserver", dialector: "sqlserver", want: "mssql"},
		{name: "custom", dialector: "clickhouse", want: "clickhouse"},
		{name: "empty", dialector: "  ", want: "unknown_sql"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := &gorm.DB{
				Config: &gorm.Config{
					Dialector: stubDialector{name: tt.dialector},
				},
			}
			assert.Equal(t, tt.want, dbSystem(db))
		})
	}

	assert.Equal(t, "unknown_sql", dbSystem(nil))
}

func BenchmarkPlugin_Callback(b *testing.B) {
	plugin := New(noop.NewTracerProvider().Tracer("bench"))
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(b, err)
	require.NoError(b, db.Use(plugin))
	require.NoError(b, db.AutoMigrate(&TracerTestUser{}))

	user := TracerTestUser{Name: "Benchmark"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		current := user
		current.ID = 0
		_ = db.Create(&current).Error
	}
}

func BenchmarkPlugin_StartEnd_Noop(b *testing.B) {
	plugin := New(noop.NewTracerProvider().Tracer("bench"))
	db := &gorm.DB{
		Config: &gorm.Config{Dialector: stubDialector{name: "postgres"}},
		Statement: &gorm.Statement{
			Table:   "orders",
			Context: context.Background(),
		},
	}
	plugin.sysAttr = attribute.String("db.system", "postgresql")
	plugin.hasSysAttr = true

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plugin.startSpan(db, &opQuery)
		plugin.endSpan(db, &opQuery)
	}
}

func newTracerProvider() (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	return provider, recorder
}

func findSpanByName(spans []sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
	for _, span := range spans {
		if span.Name() == name {
			return span
		}
	}
	return nil
}

func attrString(span sdktrace.ReadOnlySpan, key string) string {
	if span == nil {
		return ""
	}
	for _, item := range span.Attributes() {
		if string(item.Key) == key {
			return item.Value.AsString()
		}
	}
	return ""
}

func attrInt64(span sdktrace.ReadOnlySpan, key string) int64 {
	if span == nil {
		return -1
	}
	for _, item := range span.Attributes() {
		if string(item.Key) == key {
			return item.Value.AsInt64()
		}
	}
	return -1
}

type stubDialector struct {
	name string
}

func (d stubDialector) Name() string {
	return d.name
}

func (d stubDialector) Initialize(_ *gorm.DB) error {
	return nil
}

func (d stubDialector) Migrator(_ *gorm.DB) gorm.Migrator {
	return nil
}

func (d stubDialector) DataTypeOf(_ *schema.Field) string {
	return ""
}

func (d stubDialector) DefaultValueOf(_ *schema.Field) clause.Expression {
	return nil
}

func (d stubDialector) BindVarTo(_ clause.Writer, _ *gorm.Statement, _ interface{}) {}

func (d stubDialector) QuoteTo(_ clause.Writer, _ string) {}

func (d stubDialector) Explain(sql string, _ ...interface{}) string {
	return sql
}
