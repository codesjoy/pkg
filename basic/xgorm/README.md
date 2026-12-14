# xgorm

Enhanced GORM utilities with session-safe pagination, RPC context timeout governance, OpenTelemetry observability, sharding, and multi-database routing.

## Features

- **Pagination & Single-Row Helpers**: Session-isolated `WrapPageQuery` (supporting models, DTO projections, and `db.Table` map scans) and `FindOne` with zero-allocation cached reflection prototypes
- **RPC Context Timeout Governance**: Shrink-only per-SQL execution cap (`WithQueryTimeout`), `DetachContext` for async/post-commit work, and zero-cost timeout attribution (`upstream_deadline` vs `local_query_timeout` vs `upstream_canceled`)
- **Transaction Integration**: Seamless callback-first transactions via `github.com/codesjoy/pkg/basic/transaction/gorm`
- **Sharding & Routing**: Table sharding powered by `gorm.io/sharding` and primary/replica routing powered by `gorm.io/plugin/dbresolver`
- **Observability**:
  - Structured `log/slog` GORM logger with lazy SQL formatting and slow-query detection
  - OpenTelemetry connection pool metrics (`RegisterConnectionPoolMetrics` / `WithMeter`)
  - OpenTelemetry distributed tracing (`plugin/tracer` / `WithTracer`)

## Installation

```bash
go get github.com/codesjoy/pkg/basic/xgorm
```

## Quick Start

### Basic Setup

```go
package main

import (
    "log/slog"
    "time"

    "github.com/codesjoy/pkg/basic/xgorm"
    "go.opentelemetry.io/otel"
    "gorm.io/driver/postgres"
    gormlogger "gorm.io/gorm/logger"
)

func main() {
    db, err := xgorm.New(
        postgres.Open("postgres://user:pass@localhost/db"),
        xgorm.WithSlogLogger(slog.Default()),
        xgorm.WithLoggerConfig(gormlogger.Warn, 200*time.Millisecond, true),
        xgorm.WithQueryTimeout(2*time.Second),
        xgorm.WithMeter(otel.Meter("app")),
        xgorm.WithTracer(otel.Tracer("app")),
    )
    if err != nil {
        panic(err)
    }
    defer xgorm.CloseMetrics(db)

    _ = db
}
```

### Pagination & Single-Row Queries

```go
type User struct {
    ID   uint
    Name string
    Age  int
}

// Paginated query (does not mutate the passed *gorm.DB session in place)
var users []User
result, err := xgorm.WrapPageQuery(
    db.WithContext(ctx).Where("age >= ?", 18).Order("id ASC"),
    xgorm.PaginationParam{
        Pagination: true,
        Current:    1,
        PageSize:   20,
    },
    &users,
)
if err != nil {
    panic(err)
}
fmt.Printf("Total: %d, Page: %d, Size: %d\n", result.Total, result.Current, result.PageSize)

// DTO projection pagination keeps the explicit .Model(&User{}) table
type UserSummary struct {
    ID   uint
    Name string
}
var summaries []UserSummary
_, err = xgorm.WrapPageQuery(
    db.WithContext(ctx).Model(&User{}).Select("id, name"),
    xgorm.PaginationParam{Pagination: true, Current: 1, PageSize: 20},
    &summaries,
)

// Count only (no data fetch)
countRes, err := xgorm.WrapPageQuery(
    db.WithContext(ctx),
    xgorm.PaginationParam{OnlyCount: true},
    &[]User{},
)

// Single record lookup: returns (false, nil) on gorm.ErrRecordNotFound
var user User
found, err := xgorm.FindOne(db.WithContext(ctx).Where("id = ?", 1), &user)
```

### Transaction Integration

```go
import (
    "context"

    "github.com/codesjoy/pkg/basic/transaction"
    gormtx "github.com/codesjoy/pkg/basic/transaction/gorm"
)

runner := gormtx.New(db)

err := runner.Within(ctx, func(txCtx context.Context) error {
    if err := runner.DB(txCtx).Create(&user).Error; err != nil {
        return err
    }

    return transaction.AfterCommit(txCtx, func(hookCtx context.Context) error {
        // Detach from upstream RPC cancellation for best-effort post-commit cleanup
        cleanCtx, cancel := xgorm.DetachContext(hookCtx, 500*time.Millisecond)
        defer cancel()
        _ = cleanCtx
        return nil
    })
})
```

## Observability

### Structured Logger (`xgorm.Logger`)

Configured directly on `gorm.Config` via `WithLoggerConfig` and `WithSlogLogger` (order-independent), or `WithGormLogger`:

- Evaluates GORM's SQL parameter interpolation lazily—fast queries under `Warn` / `Error` log levels incur zero SQL formatting overhead or allocations.
- Automatically annotates failed context-timeout queries with `timeout_source` (`upstream_deadline`, `local_query_timeout`, or `upstream_canceled`) and remaining entry budget `ctx_budget`.

### Connection Pool Metrics (`WithMeter`)

Registers OpenTelemetry observable instruments over `sql.DBStats`:
- Gauges: `db.sql.pool.open_connections`, `db.sql.pool.in_use_connections`, `db.sql.pool.idle_connections`
- Counters: `db.sql.pool.wait_count`, `db.sql.pool.wait_duration_ms`, `db.sql.pool.max_idle_closed`, `db.sql.pool.max_lifetime_closed`

Call `xgorm.CloseMetrics(db)` (or `reporter.Stop(ctx)`) during shutdown to unregister callbacks idempotently.

### Distributed Tracing (`plugin/tracer`)

```go
import (
    "go.opentelemetry.io/otel"
    tracerplugin "github.com/codesjoy/pkg/basic/xgorm/plugin/tracer"
)

db, err := xgorm.New(
    dialector,
    xgorm.WithTracer(
        otel.Tracer("gorm"),
        // Optional: mark gorm.ErrRecordNotFound as codes.Error (default: false)
        tracerplugin.WithRecordNotFoundError(false),
    ),
)
```

- Creates `SpanKindClient` spans recording `db.operation`, `db.system`, `db.sql.table`, `db.statement`, and `db.rows_affected` after SQL generation and execution, then restores `Statement.Context` cleanly.
- By default, `gorm.ErrRecordNotFound` is **not** marked as `codes.Error` (consistent with OpenTelemetry database conventions, `xredis`, and `xmongo`).
- On `context.DeadlineExceeded` / `context.Canceled`, records `codes.Error` (preserving tail-based error trace sampling) along with `db.timeout.source` and `db.context.budget_ms`.

## RPC Context Timeout & Propagation Best Practices

1. **Shrink-Only Per-SQL Protection (`WithQueryTimeout`)**:
   - Prefer `xgorm.WithQueryTimeout(2 * time.Second)` over GORM's `gorm.Config.DefaultContextTimeout`.
   - Each SQL runs under `min(upstream_deadline, now + QueryTimeout)` with guaranteed timer cleanup and `Statement.Context` restoration. When the upstream RPC already has a tighter deadline (e.g., `150ms`), `xgorm` reuses the upstream context directly with zero allocations.
2. **Diagnosing "Victim SQL" Timeouts**:
   - If upstream gave `200ms`, earlier steps consumed `180ms`, and the final SQL normally needing `50ms` aborts at `20ms`, `Logger` and `Tracer` tag `timeout_source = "upstream_deadline"` and `ctx_budget = 20ms` (`db.context.budget_ms = 20`). Filter DB health alerts on `timeout_source == "local_query_timeout"` to avoid false database alarms when upstream budgets expire.
3. **Async & Post-Commit Detachment (`DetachContext`)**:
   - Never pass an RPC `ctx` or transaction `*gorm.DB` into a background `go func()`. Use `bgCtx, cancel := xgorm.DetachContext(ctx, 2*time.Second)` with the root `db.WithContext(bgCtx)` so trace correlation is preserved while parent RPC cancellation is detached. For guaranteed post-transaction events, use `basic/xevent/outbox` within the same transaction.

## Sharding & Multi-Database Routing

```go
db, err := xgorm.New(
    postgres.Open(primaryDSN),
    xgorm.WithSharding(sharding.Config{
        ShardingKey:         "user_id",
        NumberOfShards:      16,
        PrimaryKeyGenerator: sharding.PKSnowflake,
    }, &Order{}),
    xgorm.WithDBResolver(dbresolver.Config{
        Sources:  []gorm.Dialector{postgres.Open(primaryDSN)},
        Replicas: []gorm.Dialector{postgres.Open(replicaDSN)},
    }),
    xgorm.WithDBResolverConnPool(20, 200, time.Hour, 30*time.Minute),
)
```

Notes:
- Missing sharding key on sharded tables returns `sharding.ErrMissingShardingKey`.
- `PrepareStmt=true` is not supported together with sharding (`ErrShardingPrepareStmtUnsupported`).

## Error Handling

Available sentinel and structured errors:
- `ErrInvalidSliceType` (`IsInvalidSliceType(err)`)
- `PaginationError` (`IsPaginationError(err)`)
- `ErrNilMeter`, `ErrNilDatabase`
- `ErrShardingTablesRequired`, `ErrShardingPrepareStmtUnsupported`, `ErrDBResolverNotConfigured`
- `ErrInvalidQueryTimeout`

## Testing

```bash
# From repository root
make MODULES="basic/xgorm" test
make MODULES="basic/xgorm" test.race
make MODULES="basic/xgorm" coverage

# Benchmarks
go test -run=^$ -bench=. -benchmem ./basic/xgorm/...

# Docker-backed PostgreSQL integration tests
cd basic/xgorm && GOWORK=off go test -tags=integration ./testing/integration -v
```
