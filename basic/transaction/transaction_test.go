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

package transaction

import (
	"context"
	"errors"
	"testing"

	"github.com/codesjoy/pkg/basic/transaction/internal/scope"
)

type benchCarrierContext struct {
	context.Context
	state scope.State
}

func (c *benchCarrierContext) TransactionScope() *scope.State {
	return &c.state
}

func (c *benchCarrierContext) Value(key any) any {
	return c.Context.Value(key)
}

func TestAfterCommitReturnsErrorWithoutScope(t *testing.T) {
	t.Parallel()

	err := AfterCommit(context.Background(), func(context.Context) error { return nil })
	if !errors.Is(err, ErrAfterCommitOutsideTransaction) {
		t.Fatalf("AfterCommit() error = %v, want ErrAfterCommitOutsideTransaction", err)
	}
}

func TestAfterCommitReturnsErrorForNilHook(t *testing.T) {
	t.Parallel()

	ctx := scope.IntoContext(context.Background(), scope.New())

	err := AfterCommit(ctx, nil)
	if !errors.Is(err, ErrNilHook) {
		t.Fatalf("AfterCommit() error = %v, want ErrNilHook", err)
	}
}

func TestAfterCommitRunsHooksInRegistrationOrder(t *testing.T) {
	t.Parallel()

	state := scope.New()
	txCtx := scope.IntoContext(context.Background(), state)
	order := make([]string, 0, 2)

	if err := AfterCommit(txCtx, func(context.Context) error {
		order = append(order, "first")
		return nil
	}); err != nil {
		t.Fatalf("AfterCommit() error = %v", err)
	}
	if err := AfterCommit(txCtx, func(context.Context) error {
		order = append(order, "second")
		return nil
	}); err != nil {
		t.Fatalf("AfterCommit() error = %v", err)
	}

	if err := state.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("hook order = %v, want [first second]", order)
	}
}

func TestAfterCommitHooksRunOnlyOnce(t *testing.T) {
	t.Parallel()

	state := scope.New()
	txCtx := scope.IntoContext(context.Background(), state)
	calls := 0

	if err := AfterCommit(txCtx, func(context.Context) error {
		calls++
		return nil
	}); err != nil {
		t.Fatalf("AfterCommit() error = %v", err)
	}

	if err := state.Run(context.Background()); err != nil {
		t.Fatalf("first Run() error = %v", err)
	}
	if err := state.Run(context.Background()); err != nil {
		t.Fatalf("second Run() error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("hook calls = %d, want 1", calls)
	}
}

func TestAfterCommitReturnsErrorOnceScopeIsClosed(t *testing.T) {
	t.Parallel()

	state := scope.New()
	txCtx := scope.IntoContext(context.Background(), state)

	if err := state.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	err := AfterCommit(txCtx, func(context.Context) error { return nil })
	if !errors.Is(err, ErrAfterCommitClosed) {
		t.Fatalf("AfterCommit() error = %v, want ErrAfterCommitClosed", err)
	}
}

func TestAfterCommitAggregatesHookErrors(t *testing.T) {
	t.Parallel()

	state := scope.New()
	txCtx := scope.IntoContext(context.Background(), state)
	errFirst := errors.New("first hook failed")
	errSecond := errors.New("second hook failed")

	if err := AfterCommit(txCtx, func(context.Context) error { return errFirst }); err != nil {
		t.Fatalf("AfterCommit() error = %v", err)
	}
	if err := AfterCommit(txCtx, func(context.Context) error { return errSecond }); err != nil {
		t.Fatalf("AfterCommit() error = %v", err)
	}

	err := state.Run(context.Background())
	if !errors.Is(err, errFirst) {
		t.Fatalf("Run() error = %v, want joined errFirst", err)
	}
	if !errors.Is(err, errSecond) {
		t.Fatalf("Run() error = %v, want joined errSecond", err)
	}
}

func nopHook(context.Context) error {
	return nil
}

func BenchmarkAfterCommit_ZeroHooks(b *testing.B) {
	base := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		carrier := benchCarrierContext{Context: base}
		if err := carrier.state.Run(base); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAfterCommit_TwoInlineHooks(b *testing.B) {
	base := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		carrier := &benchCarrierContext{Context: base}
		if err := AfterCommit(carrier, nopHook); err != nil {
			b.Fatal(err)
		}
		if err := AfterCommit(carrier, nopHook); err != nil {
			b.Fatal(err)
		}
		if err := carrier.state.Run(base); err != nil {
			b.Fatal(err)
		}
	}
}
