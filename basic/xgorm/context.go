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
	"time"

	"gorm.io/gorm"
)

var noopCancel context.CancelFunc = func() {}

// DetachContext preserves context values (such as OpenTelemetry trace spans and baggage)
// while detaching from the parent context's cancellation and deadline signals.
//
// Use DetachContext for post-commit best-effort cleanup (e.g., cache invalidation) or
// asynchronous background tasks spawned from an RPC handler so parent RPC completion
// does not cancel the background database operation. When timeout > 0, an independent
// deadline is attached; callers should always defer the returned CancelFunc.
func DetachContext(
	ctx context.Context,
	timeout time.Duration,
) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(ensureContext(ctx))
	if timeout > 0 {
		return context.WithTimeout(base, timeout)
	}
	return base, noopCancel
}

type queryTimeoutKey struct{}

type queryTimeoutContext struct {
	context.Context
	prevCtx context.Context
	cancel  context.CancelFunc
}

func (c *queryTimeoutContext) Value(key any) any {
	if key == (queryTimeoutKey{}) {
		return c
	}
	return c.Context.Value(key)
}

// queryTimeoutPlugin enforces a shrink-only per-SQL execution timeout without leaking
// runtime timers or polluting Statement.Context across sequential operations.
type queryTimeoutPlugin struct {
	timeout time.Duration
}

func newQueryTimeoutPlugin(timeout time.Duration) *queryTimeoutPlugin {
	return &queryTimeoutPlugin{timeout: timeout}
}

func (p *queryTimeoutPlugin) Name() string {
	return "xgorm:query-timeout"
}

func (p *queryTimeoutPlugin) Initialize(db *gorm.DB) error {
	cb := db.Callback()
	hooks := [6]struct {
		suffix string
		before func(string, func(*gorm.DB)) error
		after  func(string, func(*gorm.DB)) error
	}{
		{
			"create",
			cb.Create().Before("gorm:create").Register,
			cb.Create().After("gorm:create").Before("tracer:after_create").Register,
		},
		{
			"query",
			cb.Query().Before("gorm:query").Register,
			cb.Query().After("gorm:query").Before("tracer:after_query").Register,
		},
		{
			"update",
			cb.Update().Before("gorm:update").Register,
			cb.Update().After("gorm:update").Before("tracer:after_update").Register,
		},
		{
			"delete",
			cb.Delete().Before("gorm:delete").Register,
			cb.Delete().After("gorm:delete").Before("tracer:after_delete").Register,
		},
		{
			"raw",
			cb.Raw().Before("gorm:raw").Register,
			cb.Raw().After("gorm:raw").Before("tracer:after_raw").Register,
		},
		{
			"row",
			cb.Row().Before("gorm:row").Register,
			cb.Row().After("gorm:row").Before("tracer:after_row").Register,
		},
	}

	for i := range hooks {
		if err := hooks[i].before("xgorm:before_timeout_"+hooks[i].suffix, p.before); err != nil {
			return err
		}
		if err := hooks[i].after("xgorm:after_timeout_"+hooks[i].suffix, p.after); err != nil {
			return err
		}
	}
	return nil
}

func (p *queryTimeoutPlugin) before(db *gorm.DB) {
	if db == nil || db.Statement == nil || p.timeout <= 0 {
		return
	}

	origCtx := ensureContext(db.Statement.Context)
	if origCtx.Err() != nil {
		return
	}

	// Shrink-only rule: when the upstream RPC context already carries a tighter or equal
	// remaining budget, reuse origCtx directly with zero allocations and zero extra timers.
	if deadline, ok := origCtx.Deadline(); ok && time.Until(deadline) <= p.timeout {
		return
	}

	timeoutCtx, cancel := context.WithTimeout(origCtx, p.timeout)
	db.Statement.Context = &queryTimeoutContext{
		Context: timeoutCtx,
		prevCtx: origCtx,
		cancel:  cancel,
	}
}

func (p *queryTimeoutPlugin) after(db *gorm.DB) {
	if db == nil || db.Statement == nil || db.Statement.Context == nil {
		return
	}

	state, ok := db.Statement.Context.Value(queryTimeoutKey{}).(*queryTimeoutContext)
	if !ok || state == nil {
		return
	}

	if state.cancel != nil {
		state.cancel()
		state.cancel = nil
	}
	if db.Statement.Context == state {
		db.Statement.Context = state.prevCtx
	}
}
