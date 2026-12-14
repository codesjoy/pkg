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

package scope

import (
	"context"
	"errors"
	"sync"
)

// ErrClosed indicates the transaction scope has already completed.
var ErrClosed = errors.New("transaction scope has already completed")

type stateKey struct{}

// Carrier can be implemented by adapter transaction contexts to provide O(1)
// direct access to the attached State without walking the context chain.
type Carrier interface {
	TransactionScope() *State
}

// State stores after-commit hooks for one transaction scope.
// The zero value of State is ready for use.
type State struct {
	hooks  []func(context.Context) error
	inline [2]func(context.Context) error
	mu     sync.Mutex
	closed bool
}

// New allocates a fresh transaction scope state.
func New() *State {
	return &State{}
}

// IntoContext stores state in ctx and returns the derived context.
func IntoContext(ctx context.Context, state *State) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, stateKey{}, state)
}

// FromContext retrieves transaction scope state from ctx.
func FromContext(ctx context.Context) (*State, bool) {
	if ctx == nil {
		return nil, false
	}
	if carrier, ok := ctx.(Carrier); ok {
		state := carrier.TransactionScope()
		return state, state != nil
	}
	state, ok := ctx.Value(stateKey{}).(*State)
	if !ok || state == nil {
		return nil, false
	}
	return state, true
}

// Run executes the transaction scope attached to txCtx with hookCtx as the hook
// execution context.
func Run(txCtx context.Context, hookCtx context.Context) error {
	state, ok := FromContext(txCtx)
	if !ok {
		return nil
	}
	return state.Run(hookCtx)
}

// Add appends hook to the transaction scope.
func (s *State) Add(hook func(context.Context) error) error {
	if hook == nil {
		return nil
	}
	if s == nil {
		return ErrClosed
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.hooks == nil {
		s.hooks = s.inline[:0]
	}
	overflowingInline := len(s.hooks) == len(s.inline) && &s.hooks[0] == &s.inline[0]
	s.hooks = append(s.hooks, hook)
	if overflowingInline {
		s.inline = [2]func(context.Context) error{}
	}
	s.mu.Unlock()
	return nil
}

// Run closes the scope, executes hooks once in registration order, releases
// hook references for GC, and joins returned errors.
func (s *State) Run(ctx context.Context) error {
	if s == nil {
		return nil
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	hooks := s.hooks
	s.hooks = nil
	s.mu.Unlock()

	if len(hooks) == 0 {
		return nil
	}

	var errs []error
	for i, hook := range hooks {
		err := hook(ctx)
		hooks[i] = nil
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
