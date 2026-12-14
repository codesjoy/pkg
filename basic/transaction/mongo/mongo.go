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

	"github.com/codesjoy/pkg/basic/transaction"
	"github.com/codesjoy/pkg/basic/transaction/internal/scope"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Config controls default session and transaction options for the runner.
type Config struct {
	SessionOptions     []options.Lister[options.SessionOptions]
	TransactionOptions []options.Lister[options.TransactionOptions]
}

// Option customizes the Mongo transaction runner.
type Option func(*Runner)

type transactionMarkerKey struct{}

type txContext struct {
	context.Context
	client *mongo.Client
	state  scope.State
}

func (c *txContext) TransactionScope() *scope.State {
	return &c.state
}

func (c *txContext) Value(key any) any {
	if _, ok := key.(transactionMarkerKey); ok {
		return c.client
	}
	return c.Context.Value(key)
}

type transactionSessionRunner interface {
	EndSession(context.Context)
	WithTransaction(
		context.Context,
		func(context.Context) (any, error),
		...options.Lister[options.TransactionOptions],
	) (any, error)
}

// Runner executes REQUIRED transactions over the MongoDB driver.
type Runner struct {
	client       *mongo.Client
	cfg          Config
	startSession func(
		*mongo.Client,
		...options.Lister[options.SessionOptions],
	) (transactionSessionRunner, error)
}

// New constructs a REQUIRED transaction runner over a MongoDB client.
func New(client *mongo.Client, opts ...Option) *Runner {
	runner := &Runner{client: client}
	for _, opt := range opts {
		if opt != nil {
			opt(runner)
		}
	}
	return runner
}

// WithDefaultConfig overrides the runner's default session and transaction options.
func WithDefaultConfig(cfg Config) Option {
	cloned := cloneConfig(cfg)
	return func(r *Runner) {
		r.cfg = cloned
	}
}

// Within reuses an existing transaction in ctx or starts a new one.
func (r *Runner) Within(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if r == nil || r.client == nil {
		return mongo.ErrClientDisconnected
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r.hasActiveTransaction(ctx) {
		return fn(ctx)
	}

	sessionRunner, err := r.openSession(r.cfg.SessionOptions...)
	if err != nil {
		return err
	}
	defer sessionRunner.EndSession(ctx)

	var committedScope *scope.State
	_, err = sessionRunner.WithTransaction(
		ctx,
		func(sessCtx context.Context) (any, error) {
			attemptCtx := &txContext{
				client: r.client,
			}
			attemptCtx.Context = scope.IntoContext(sessCtx, &attemptCtx.state)
			committedScope = &attemptCtx.state
			return nil, fn(attemptCtx)
		},
		r.cfg.TransactionOptions...,
	)
	if err != nil {
		return err
	}

	if committedScope == nil {
		return nil
	}
	if err := committedScope.Run(ctx); err != nil {
		return errors.Join(transaction.ErrAfterCommitFailed, err)
	}
	return nil
}

func (r *Runner) openSession(
	opts ...options.Lister[options.SessionOptions],
) (transactionSessionRunner, error) {
	if r.startSession != nil {
		return r.startSession(r.client, opts...)
	}
	return r.client.StartSession(opts...)
}

func (r *Runner) hasActiveTransaction(ctx context.Context) bool {
	if tc, ok := ctx.(*txContext); ok {
		return tc.client == r.client && mongo.SessionFromContext(tc.Context) != nil
	}
	client, ok := markerClientFromContext(ctx)
	return ok && client == r.client && mongo.SessionFromContext(ctx) != nil
}

func cloneConfig(cfg Config) Config {
	cloned := Config{}
	if len(cfg.SessionOptions) > 0 {
		cloned.SessionOptions = append(
			[]options.Lister[options.SessionOptions](nil),
			cfg.SessionOptions...,
		)
	}
	if len(cfg.TransactionOptions) > 0 {
		cloned.TransactionOptions = append(
			[]options.Lister[options.TransactionOptions](nil),
			cfg.TransactionOptions...,
		)
	}
	return cloned
}

func withMarker(ctx context.Context, client *mongo.Client) context.Context {
	return context.WithValue(ctx, transactionMarkerKey{}, client)
}

func markerClientFromContext(ctx context.Context) (*mongo.Client, bool) {
	if ctx == nil {
		return nil, false
	}
	client, ok := ctx.Value(transactionMarkerKey{}).(*mongo.Client)
	return client, ok && client != nil
}
