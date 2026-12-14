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

package mongotx

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/codesjoy/pkg/basic/transaction"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
)

type testContextKey struct{}

func testNilContext() context.Context {
	return nil
}

func TestWithinRequiresClientAndHandlesActiveMarkerWithNilRunner(t *testing.T) {
	t.Parallel()

	var runner *Runner

	err := runner.Within(context.Background(), func(context.Context) error { return nil })
	if !errors.Is(err, mongo.ErrClientDisconnected) {
		t.Fatalf("Within() error = %v, want mongo.ErrClientDisconnected", err)
	}

	// Ensure a nil Runner does not panic even when ctx already carries another client's marker.
	markedCtx := withMarker(context.Background(), &mongo.Client{})
	err = mongo.WithSession(markedCtx, new(mongo.Session), func(sessCtx context.Context) error {
		return runner.Within(sessCtx, func(context.Context) error { return nil })
	})
	if !errors.Is(err, mongo.ErrClientDisconnected) {
		t.Fatalf("nilRunner.Within(markedCtx) error = %v, want mongo.ErrClientDisconnected", err)
	}
}

func TestWithinAllowsNilContextAndNilFunc(t *testing.T) {
	t.Parallel()

	runner := New(nil, nil)

	if err := runner.Within(testNilContext(), nil); err != nil {
		t.Fatalf("Within(nil, nil) error = %v", err)
	}

	activeRunner := New(&mongo.Client{})
	activeRunner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return &fakeTransactionRunner{session: new(mongo.Session)}, nil
	}
	if err := activeRunner.Within(testNilContext(), func(txCtx context.Context) error {
		if txCtx == nil {
			t.Fatal("callback ctx = nil, want non-nil")
		}
		return nil
	}); err != nil {
		t.Fatalf("Within(nil, fn) error = %v", err)
	}
}

func TestWithinPassesDefaultConfigAndCallbackContext(t *testing.T) {
	t.Parallel()

	sessionOpt := options.Session().SetDefaultTransactionOptions(options.Transaction())
	txOpt := options.Transaction().SetReadConcern(readconcern.Majority())

	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	var gotSessionOptions []options.Lister[options.SessionOptions]

	runner := New(
		&mongo.Client{},
		WithDefaultConfig(Config{
			SessionOptions:     []options.Lister[options.SessionOptions]{sessionOpt},
			TransactionOptions: []options.Lister[options.TransactionOptions]{txOpt},
		}),
	)
	runner.startSession = func(
		_ *mongo.Client,
		opts ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		gotSessionOptions = append([]options.Lister[options.SessionOptions](nil), opts...)
		return fake, nil
	}

	ctx := context.WithValue(context.Background(), testContextKey{}, "outer")
	err := runner.Within(ctx, func(txCtx context.Context) error {
		if mongo.SessionFromContext(txCtx) == nil {
			t.Fatal("SessionFromContext(txCtx) = nil, want active session")
		}
		if got := txCtx.Value(testContextKey{}); got != "outer" {
			t.Fatalf("txCtx.Value() = %v, want outer", got)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if len(gotSessionOptions) != 1 {
		t.Fatalf("session options len = %d, want 1", len(gotSessionOptions))
	}
	if reflect.ValueOf(gotSessionOptions[0]).Pointer() != reflect.ValueOf(sessionOpt).Pointer() {
		t.Fatal("session option pointer mismatch")
	}
	if len(fake.txOptions) != 1 {
		t.Fatalf("transaction options len = %d, want 1", len(fake.txOptions))
	}
	if reflect.ValueOf(fake.txOptions[0]).Pointer() != reflect.ValueOf(txOpt).Pointer() {
		t.Fatal("transaction option pointer mismatch")
	}
	if fake.endCtx != ctx {
		t.Fatal("EndSession() received unexpected context")
	}
}

func TestWithinReusesExistingTransactionDirectAndWrapped(t *testing.T) {
	t.Parallel()

	startCalls := 0
	fake := &fakeTransactionRunner{session: new(mongo.Session)}

	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		startCalls++
		return fake, nil
	}

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := runner.Within(ctx, func(inner context.Context) error {
			if mongo.SessionFromContext(inner) == nil {
				t.Fatal("SessionFromContext(inner) = nil, want active session")
			}
			return nil
		}); err != nil {
			return err
		}

		wrapped := context.WithValue(ctx, testContextKey{}, "wrapped")
		return runner.Within(wrapped, func(inner context.Context) error {
			if mongo.SessionFromContext(inner) == nil {
				t.Fatal("SessionFromContext(wrapped inner) = nil, want active session")
			}
			return transaction.AfterCommit(inner, func(context.Context) error {
				return nil
			})
		})
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if startCalls != 1 {
		t.Fatalf("startSession calls = %d, want 1", startCalls)
	}
}

func TestWithinResetsHooksWhenWithTransactionRetries(t *testing.T) {
	t.Parallel()

	transientErr := errors.New("transient write conflict")
	fake := &fakeTransactionRunner{
		session:      new(mongo.Session),
		retryOnError: transientErr,
	}

	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return fake, nil
	}

	attempts := 0
	var executed []string
	err := runner.Within(context.Background(), func(txCtx context.Context) error {
		attempts++
		attemptLabel := "attempt-1"
		if attempts == 2 {
			attemptLabel = "attempt-2"
		}
		if err := transaction.AfterCommit(txCtx, func(context.Context) error {
			executed = append(executed, attemptLabel)
			return nil
		}); err != nil {
			return err
		}
		if attempts == 1 {
			return transientErr
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if attempts != 2 {
		t.Fatalf("callback attempts = %d, want 2", attempts)
	}
	if len(executed) != 1 || executed[0] != "attempt-2" {
		t.Fatalf("executed hooks = %v, want [attempt-2]", executed)
	}
}

func TestWithinSkipsCommitHooksOnRollback(t *testing.T) {
	t.Parallel()

	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	called := false
	sentinel := errors.New("rollback")
	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return fake, nil
	}

	err := runner.Within(context.Background(), func(ctx context.Context) error {
		if err := transaction.AfterCommit(ctx, func(context.Context) error {
			called = true
			return nil
		}); err != nil {
			t.Fatalf("AfterCommit() error = %v", err)
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Within() error = %v, want sentinel", err)
	}
	if called {
		t.Fatal("after-commit hook ran on rollback")
	}
}

func TestWithinRunsCommitHooksInOrderAfterCommit(t *testing.T) {
	t.Parallel()

	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	order := make([]string, 0, 2)
	ctx := context.WithValue(context.Background(), testContextKey{}, "outer")
	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return fake, nil
	}

	err := runner.Within(ctx, func(txCtx context.Context) error {
		if err := transaction.AfterCommit(txCtx, func(hookCtx context.Context) error {
			if mongo.SessionFromContext(hookCtx) != nil {
				t.Fatal("SessionFromContext(hookCtx) != nil, want no transaction session")
			}
			if got := hookCtx.Value(testContextKey{}); got != "outer" {
				t.Fatalf("hookCtx.Value() = %v, want outer", got)
			}
			order = append(order, "first")
			return nil
		}); err != nil {
			t.Fatalf("AfterCommit() error = %v", err)
		}
		if err := transaction.AfterCommit(txCtx, func(context.Context) error {
			order = append(order, "second")
			return nil
		}); err != nil {
			t.Fatalf("AfterCommit() error = %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("hook order = %v, want [first second]", order)
	}
}

func TestWithinReturnsJoinedAfterCommitErrors(t *testing.T) {
	t.Parallel()

	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	hookErr := errors.New("hook failed")
	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return fake, nil
	}

	err := runner.Within(context.Background(), func(ctx context.Context) error {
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
}

func TestWithinReturnsStartSessionError(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("start session failed")
	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return nil, sentinel
	}

	err := runner.Within(context.Background(), func(context.Context) error { return nil })
	if !errors.Is(err, sentinel) {
		t.Fatalf("Within() error = %v, want sentinel", err)
	}
}

func TestWithinDoesNotReuseMarkerWithoutSession(t *testing.T) {
	t.Parallel()

	startCalls := 0
	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	client := &mongo.Client{}

	runner := New(client)
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		startCalls++
		return fake, nil
	}

	ctx := withMarker(context.Background(), client)
	err := runner.Within(ctx, func(txCtx context.Context) error {
		if mongo.SessionFromContext(txCtx) == nil {
			t.Fatal("SessionFromContext(txCtx) = nil, want active session")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if startCalls != 1 {
		t.Fatalf("startSession calls = %d, want 1", startCalls)
	}
}

func TestWithinDoesNotReuseMarkerForDifferentClient(t *testing.T) {
	t.Parallel()

	startCalls := 0
	fake := &fakeTransactionRunner{session: new(mongo.Session)}

	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		startCalls++
		return fake, nil
	}

	ctx := withMarker(context.Background(), &mongo.Client{})
	err := mongo.WithSession(ctx, new(mongo.Session), func(sessionCtx context.Context) error {
		return runner.Within(sessionCtx, func(txCtx context.Context) error {
			if mongo.SessionFromContext(txCtx) == nil {
				t.Fatal("SessionFromContext(txCtx) = nil, want active session")
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("WithSession() error = %v", err)
	}
	if startCalls != 1 {
		t.Fatalf("startSession calls = %d, want 1", startCalls)
	}
}

func TestWithDefaultConfigClonesInput(t *testing.T) {
	t.Parallel()

	sessionOpt := options.Session().SetSnapshot(true)
	txOpt := options.Transaction().SetReadConcern(readconcern.Majority())
	cfg := Config{
		SessionOptions:     []options.Lister[options.SessionOptions]{sessionOpt},
		TransactionOptions: []options.Lister[options.TransactionOptions]{txOpt},
	}

	runner := New(&mongo.Client{}, WithDefaultConfig(cfg))
	cfg.SessionOptions[0] = options.Session()
	cfg.TransactionOptions[0] = options.Transaction()

	if got := reflect.ValueOf(
		runner.cfg.SessionOptions[0],
	).Pointer(); got != reflect.ValueOf(sessionOpt).Pointer() {
		t.Fatal("runner session options changed after input mutation")
	}
	if got := reflect.ValueOf(
		runner.cfg.TransactionOptions[0],
	).Pointer(); got != reflect.ValueOf(txOpt).Pointer() {
		t.Fatal("runner transaction options changed after input mutation")
	}

	cloned := cloneConfig(cfg)
	cfg.SessionOptions = append(cfg.SessionOptions, options.Session())
	cfg.TransactionOptions = append(cfg.TransactionOptions, options.Transaction())
	if len(cloned.SessionOptions) != 1 {
		t.Fatalf("cloned session options len = %d, want 1", len(cloned.SessionOptions))
	}
	if len(cloned.TransactionOptions) != 1 {
		t.Fatalf("cloned transaction options len = %d, want 1", len(cloned.TransactionOptions))
	}
}

func TestMarkerHelpersAndRealClientOpenSession(t *testing.T) {
	t.Parallel()

	if client, ok := markerClientFromContext(testNilContext()); ok || client != nil {
		t.Fatalf("markerClientFromContext(nil) = (%v, %v), want (nil, false)", client, ok)
	}

	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://127.0.0.1:27017"))
	if err != nil {
		t.Fatalf("mongo.Connect() error = %v", err)
	}
	defer func() {
		_ = client.Disconnect(context.Background())
	}()

	ctx := withMarker(context.Background(), client)
	gotClient, ok := markerClientFromContext(ctx)
	if !ok || gotClient != client {
		t.Fatal("markerClientFromContext() did not return injected client")
	}

	runner := New(client)
	sess, err := runner.openSession()
	if err != nil {
		t.Fatalf("openSession() error = %v", err)
	}
	sess.EndSession(context.Background())
}

type fakeTransactionRunner struct {
	session      *mongo.Session
	endCtx       context.Context
	txOptions    []options.Lister[options.TransactionOptions]
	retryOnError error
}

func (r *fakeTransactionRunner) EndSession(ctx context.Context) {
	r.endCtx = ctx
}

func (r *fakeTransactionRunner) WithTransaction(
	ctx context.Context,
	fn func(context.Context) (any, error),
	opts ...options.Lister[options.TransactionOptions],
) (any, error) {
	if len(opts) > 0 {
		r.txOptions = opts
	}

	sess := r.session
	if sess == nil {
		sess = new(mongo.Session)
	}

	for {
		var result any
		err := mongo.WithSession(ctx, sess, func(sessionCtx context.Context) error {
			var callErr error
			result, callErr = fn(sessionCtx)
			return callErr
		})
		if err != nil && r.retryOnError != nil && errors.Is(err, r.retryOnError) {
			r.retryOnError = nil
			continue
		}
		return result, err
	}
}

func nopMongoHook(context.Context) error {
	return nil
}

func BenchmarkRunnerWithin_NoHooks(b *testing.B) {
	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	runner := New(&mongo.Client{})
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return fake, nil
	}
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		if err := runner.Within(ctx, nopMongoHook); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRunnerWithin_WithConfigAndHooks(b *testing.B) {
	fake := &fakeTransactionRunner{session: new(mongo.Session)}
	runner := New(
		&mongo.Client{},
		WithDefaultConfig(Config{
			SessionOptions:     []options.Lister[options.SessionOptions]{options.Session()},
			TransactionOptions: []options.Lister[options.TransactionOptions]{options.Transaction()},
		}),
	)
	runner.startSession = func(
		_ *mongo.Client,
		_ ...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error) {
		return fake, nil
	}
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		err := runner.Within(ctx, func(txCtx context.Context) error {
			if err := transaction.AfterCommit(txCtx, nopMongoHook); err != nil {
				return err
			}
			return transaction.AfterCommit(txCtx, nopMongoHook)
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRunnerWithin_Nested(b *testing.B) {
	client := &mongo.Client{}
	runner := New(client)
	sessCtx := mongo.NewSessionContext(context.Background(), new(mongo.Session))
	txCtx := &txContext{
		Context: sessCtx,
		client:  client,
	}

	b.ReportAllocs()
	for b.Loop() {
		if err := runner.Within(txCtx, nopMongoHook); err != nil {
			b.Fatal(err)
		}
	}
}
