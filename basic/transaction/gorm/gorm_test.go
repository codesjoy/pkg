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

package gormtx

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/codesjoy/pkg/basic/transaction"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type testContextKey struct{}

type hookedWidget struct {
	ID      uint `gorm:"primaryKey"`
	Name    string
	onAfter func(*gorm.DB) error `gorm:"-"`
}

func (w *hookedWidget) AfterCreate(tx *gorm.DB) error {
	if w.onAfter != nil {
		return w.onAfter(tx)
	}
	return nil
}

func testNilContext() context.Context {
	return nil
}

func openTestDB(tb testing.TB) *gorm.DB {
	tb.Helper()

	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", tb.Name())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	if err != nil {
		tb.Fatalf("gorm.Open() error = %v", err)
	}
	return db
}

func TestRequiredStartsTransactionWhenMissing(t *testing.T) {
	runner := New(openTestDB(t))

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if runner.DB(ctx) == nil {
			t.Fatal("Runner.DB() = nil, want active tx")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
}

func TestWithinReusesExistingTransaction(t *testing.T) {
	db := openTestDB(t)
	runner := New(db)

	err := db.Transaction(func(tx *gorm.DB) error {
		txCtx := WithDB(context.Background(), tx)
		return runner.Within(txCtx, func(ctx context.Context) error {
			if got := runner.DB(ctx); got != tx {
				t.Fatal("Within() did not reuse existing tx")
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("db.Transaction() error = %v", err)
	}
}

func TestWithinRunsCommitHooksAfterCommit(t *testing.T) {
	db := openTestDB(t)
	runner := New(db)
	called := false

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := transaction.AfterCommit(ctx, func(hookCtx context.Context) error {
			called = true
			if got := runner.DB(hookCtx); got != db {
				t.Fatal("Runner.DB(hookCtx) did not resolve to base db")
			}
			return nil
		}); err != nil {
			t.Fatalf("AfterCommit() error = %v", err)
		}
		if called {
			t.Fatal("commit hook ran before commit")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if !called {
		t.Fatal("commit hook did not run after commit")
	}
}

func TestWithinAfterCommitCanStartFollowUpTransaction(t *testing.T) {
	type widget struct {
		ID   uint `gorm:"primaryKey"`
		Name string
	}

	db := openTestDB(t)
	if err := db.AutoMigrate(&widget{}); err != nil {
		t.Fatalf("AutoMigrate() error = %v", err)
	}

	runner := New(db)
	followUpRollback := errors.New("follow-up rollback")
	followUpHookCalled := false

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := runner.DB(ctx).Create(&widget{Name: "primary"}).Error; err != nil {
			return err
		}
		return transaction.AfterCommit(ctx, func(hookCtx context.Context) error {
			// A failed follow-up Within must roll back atomically instead of auto-committing.
			err := runner.Within(hookCtx, func(tx2Ctx context.Context) error {
				if err := runner.DB(tx2Ctx).
					Create(&widget{Name: "rolled-back-followup"}).
					Error; err != nil {
					return err
				}
				return followUpRollback
			})
			if !errors.Is(err, followUpRollback) {
				return fmt.Errorf("follow-up rollback err = %v, want %v", err, followUpRollback)
			}

			// A succeeding follow-up Within must commit and run its own AfterCommit hooks.
			return runner.Within(hookCtx, func(tx3Ctx context.Context) error {
				if err := runner.DB(tx3Ctx).
					Create(&widget{Name: "committed-followup"}).
					Error; err != nil {
					return err
				}
				return transaction.AfterCommit(tx3Ctx, func(context.Context) error {
					followUpHookCalled = true
					return nil
				})
			})
		})
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if !followUpHookCalled {
		t.Fatal("follow-up AfterCommit hook did not run")
	}

	var rolledBackCount int64
	if err := db.Model(&widget{}).
		Where("name = ?", "rolled-back-followup").
		Count(&rolledBackCount).
		Error; err != nil {
		t.Fatalf("Count() error = %v", err)
	}
	if rolledBackCount != 0 {
		t.Fatalf("rolled-back follow-up rows = %d, want 0", rolledBackCount)
	}

	var committedCount int64
	if err := db.Model(&widget{}).
		Where("name = ?", "committed-followup").
		Count(&committedCount).
		Error; err != nil {
		t.Fatalf("Count() error = %v", err)
	}
	if committedCount != 1 {
		t.Fatalf("committed follow-up rows = %d, want 1", committedCount)
	}
}

func TestWithinPropagatesTxContextToGORMModelHooks(t *testing.T) {
	db := openTestDB(t)
	if err := db.AutoMigrate(&hookedWidget{}); err != nil {
		t.Fatalf("AutoMigrate() error = %v", err)
	}

	runner := New(db)
	afterCommitCalled := false

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		record := &hookedWidget{
			Name: "model-hook",
			onAfter: func(tx *gorm.DB) error {
				return transaction.AfterCommit(tx.Statement.Context, func(context.Context) error {
					afterCommitCalled = true
					return nil
				})
			},
		}
		return runner.DB(ctx).Create(record).Error
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if !afterCommitCalled {
		t.Fatal("AfterCommit registered from GORM model hook did not run")
	}
}

func TestWithinSkipsCommitHooksOnRollback(t *testing.T) {
	runner := New(openTestDB(t))
	called := false
	rollbackErr := errors.New("rollback")

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := transaction.AfterCommit(ctx, func(context.Context) error {
			called = true
			return nil
		}); err != nil {
			t.Fatalf("AfterCommit() error = %v", err)
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("Within() error = %v, want rollbackErr", err)
	}
	if called {
		t.Fatal("commit hook ran on rollback")
	}
}

func TestWithinNestedRunsHooksOnceAfterOuterCommit(t *testing.T) {
	runner := New(openTestDB(t))
	order := make([]string, 0, 2)

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := transaction.AfterCommit(ctx, func(context.Context) error {
			order = append(order, "outer")
			return nil
		}); err != nil {
			t.Fatalf("AfterCommit() error = %v", err)
		}
		wrapped := context.WithValue(ctx, testContextKey{}, "wrapped")
		return runner.Within(wrapped, func(inner context.Context) error {
			if got := inner.Value(testContextKey{}); got != "wrapped" {
				t.Fatalf("inner.Value() = %v, want wrapped", got)
			}
			if got := runner.DB(inner); got == nil {
				t.Fatal("Runner.DB() = nil, want active tx")
			}
			if err := transaction.AfterCommit(inner, func(context.Context) error {
				order = append(order, "inner")
				return nil
			}); err != nil {
				t.Fatalf("AfterCommit() error = %v", err)
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if len(order) != 2 || order[0] != "outer" || order[1] != "inner" {
		t.Fatalf("hook order = %v, want [outer inner]", order)
	}
}

func TestWithDBAndDBUseDefaultSlot(t *testing.T) {
	db := openTestDB(t)
	ctx := WithDB(testNilContext(), db)

	if got := DB(ctx); got != db {
		t.Fatal("DB() did not return injected db")
	}
	if got := DB(testNilContext()); got != nil {
		t.Fatalf("DB(nil) = %v, want nil", got)
	}
}

func TestCustomContextSlotIsolationAndZeroSlotSafety(t *testing.T) {
	db1 := openTestDB(t)
	db2 := openTestDB(t)

	slot1 := NewContextSlot()
	slot2 := NewContextSlot()
	var zeroSlot ContextSlot

	if got := zeroSlot.FromContext(context.Background()); got != nil {
		t.Fatalf("zeroSlot.FromContext() = %v, want nil", got)
	}
	zeroCtx := zeroSlot.IntoContext(testNilContext(), db1)
	if zeroCtx == nil {
		t.Fatal("zeroSlot.IntoContext(nil) = nil, want non-nil context")
	}

	// Zero-value slot option and nil option must not break default slot.
	defaultRunner := New(db1, nil, WithContextSlot(zeroSlot))
	if defaultRunner.slot != defaultSlot {
		t.Fatal("WithContextSlot(zeroSlot) overwrote defaultSlot")
	}

	runner1 := New(db1, WithContextSlot(slot1))
	runner2 := New(db2, WithContextSlot(slot2))

	baseCtx := context.WithValue(context.Background(), testContextKey{}, "root")
	err := runner1.Within(baseCtx, func(ctx1 context.Context) error {
		return runner2.Within(ctx1, func(ctx2 context.Context) error {
			if got := ctx2.Value(testContextKey{}); got != "root" {
				t.Fatalf("ctx2.Value() = %v, want root", got)
			}
			tx1 := runner1.DB(ctx2)
			tx2 := runner2.DB(ctx2)
			if tx1 == nil || tx1 == db1 {
				t.Fatal("runner1.DB(ctx2) did not resolve active tx1")
			}
			if tx2 == nil || tx2 == db2 {
				t.Fatal("runner2.DB(ctx2) did not resolve active tx2")
			}
			if tx1 == tx2 {
				t.Fatal("isolated slots returned identical *gorm.DB")
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("nested multi-slot Within() error = %v", err)
	}
}

func TestRunnerDBFallsBackToBaseDBAndHandlesNilRunner(t *testing.T) {
	db := openTestDB(t)
	runner := New(db)

	if got := runner.DB(context.Background()); got != db {
		t.Fatal("Runner.DB() did not fall back to base db")
	}

	var nilRunner *Runner
	if got := nilRunner.DB(context.Background()); got != nil {
		t.Fatalf("nilRunner.DB() = %v, want nil", got)
	}
	err := nilRunner.Within(context.Background(), func(context.Context) error { return nil })
	if !errors.Is(err, gorm.ErrInvalidDB) {
		t.Fatalf("nilRunner.Within() error = %v, want gorm.ErrInvalidDB", err)
	}
}

func TestWithinReturnsInvalidDBWhenBaseDBIsNil(t *testing.T) {
	runner := New(nil)

	err := runner.Within(context.Background(), func(context.Context) error { return nil })
	if !errors.Is(err, gorm.ErrInvalidDB) {
		t.Fatalf("Within() error = %v, want gorm.ErrInvalidDB", err)
	}
}

func TestWithinAllowsNilContextAndNilFunc(t *testing.T) {
	runner := New(openTestDB(t))

	if err := runner.Within(testNilContext(), nil); err != nil {
		t.Fatalf("Within(nil, nil) error = %v", err)
	}

	// Also ensure Within(nil, nonNilFn) normalizes context cleanly.
	if err := runner.Within(testNilContext(), func(ctx context.Context) error {
		if ctx == nil {
			t.Fatal("callback ctx = nil, want non-nil")
		}
		return nil
	}); err != nil {
		t.Fatalf("Within(nil, fn) error = %v", err)
	}
}

func TestWithinReturnsAfterCommitErrorsAfterCommit(t *testing.T) {
	type widget struct {
		ID   uint `gorm:"primaryKey"`
		Name string
	}

	db := openTestDB(t)
	if err := db.AutoMigrate(&widget{}); err != nil {
		t.Fatalf("AutoMigrate() error = %v", err)
	}

	runner := New(db)
	hookErr := errors.New("hook failed")

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := runner.DB(ctx).Create(&widget{Name: "saved"}).Error; err != nil {
			return err
		}
		return transaction.AfterCommit(ctx, func(context.Context) error {
			return hookErr
		})
	})
	if !errors.Is(err, transaction.ErrAfterCommitFailed) {
		t.Fatalf("Within() error = %v, want ErrAfterCommitFailed", err)
	}
	if !errors.Is(err, hookErr) {
		t.Fatalf("Within() error = %v, want joined hookErr", err)
	}

	var count int64
	if db.Model(&widget{}).Where("name = ?", "saved").Count(&count).Error != nil {
		t.Fatal("Count() failed")
	}
	if count != 1 {
		t.Fatalf("committed rows = %d, want 1", count)
	}
}

func nopGormHook(context.Context) error {
	return nil
}

func BenchmarkRunnerDB_HotPath(b *testing.B) {
	db := openTestDB(b)
	runner := New(db)
	txCtx := &txContext{
		Context: context.Background(),
		slotKey: runner.slot.key,
		tx:      db,
	}

	b.ReportAllocs()
	for b.Loop() {
		if got := runner.DB(txCtx); got != db {
			b.Fatal("unexpected DB")
		}
	}
}

func BenchmarkRunnerWithin_Nested(b *testing.B) {
	db := openTestDB(b)
	runner := New(db)
	txCtx := &txContext{
		Context: context.Background(),
		slotKey: runner.slot.key,
		tx:      db,
	}

	b.ReportAllocs()
	for b.Loop() {
		if err := runner.Within(txCtx, nopGormHook); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRunnerWithin_NoHooks(b *testing.B) {
	runner := New(openTestDB(b))
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		if err := runner.Within(ctx, nopGormHook); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRunnerWithin_WithHooks(b *testing.B) {
	runner := New(openTestDB(b))
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		err := runner.Within(ctx, func(txCtx context.Context) error {
			if err := transaction.AfterCommit(txCtx, nopGormHook); err != nil {
				return err
			}
			return transaction.AfterCommit(txCtx, nopGormHook)
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
