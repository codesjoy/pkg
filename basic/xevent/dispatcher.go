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

package xevent

import (
	"context"
	"fmt"
	"reflect"
)

type dispatchFunc = Next

type eventBinding struct {
	prototypeType reflect.Type
	newEvent      func() Event
	handler       dispatchFunc
	direct        func(context.Context, []byte) error
	chain         Next
}

// Dispatcher routes subscribed event messages to typed handlers.
// Configure it with On, Use, and SetFallback before calling Handle; those
// configuration methods are not safe to call concurrently with Handle.
type Dispatcher struct {
	bindings    map[string]*eventBinding
	fallback    FallbackHandler
	middlewares []Middleware
}

// NewDispatcher creates a typed event dispatcher.
func NewDispatcher() *Dispatcher {
	return &Dispatcher{
		bindings: make(map[string]*eventBinding),
	}
}

// Handle decodes one subscribed message and routes it through the dispatcher
// middleware chain to its bound typed handler.
func (d *Dispatcher) Handle(ctx context.Context, msg *Message) error {
	if d == nil {
		return ErrInvalidEventBinding
	}
	if msg == nil {
		return ErrNilMessage
	}
	if msg.EventType == "" {
		return ErrEventTypeRequired
	}

	binding := d.bindings[msg.EventType]
	if binding == nil || binding.handler == nil {
		// Step 2: no typed handler — try fallback.
		if d.fallback != nil {
			return d.fallback(ctx, msg)
		}
		return ErrNoHandlers
	}

	// Fast path: when no middleware is configured, decode and invoke the typed
	// handler directly without EventContext allocation or reflection checks.
	if len(d.middlewares) == 0 {
		return binding.direct(ctx, msg.Payload)
	}

	// Middleware path: decode once, run the pre-compiled per-binding chain.
	event := binding.newEvent()
	if err := event.UnmarshalPayload(msg.Payload); err != nil {
		return err
	}

	eventCtx := &EventContext{Message: msg, Event: event, orig: event}
	return filterDiscardErrors(binding.chain(ctx, eventCtx))
}

// Use appends event middleware to the dispatcher chain.
// Middleware is executed in registration order once for each typed message.
// A nil middleware or nil dispatcher is ignored.
func (d *Dispatcher) Use(middlewares ...Middleware) {
	if d == nil || len(middlewares) == 0 {
		return
	}

	valid := make([]Middleware, 0, len(middlewares))
	for _, middleware := range middlewares {
		if isNilValue(middleware) {
			continue
		}
		valid = append(valid, middleware)
	}
	if len(valid) == 0 {
		return
	}
	next := make([]Middleware, len(d.middlewares)+len(valid))
	copy(next, d.middlewares)
	copy(next[len(d.middlewares):], valid)
	d.middlewares = next
	for _, binding := range d.bindings {
		if binding != nil && binding.handler != nil {
			binding.chain = composeEventMiddleware(d.middlewares, binding.handler)
		}
	}
}

// On binds one typed handler to a dispatcher and automatically registers the
// underlying event type. An event type can only be bound once.
func On[T Event](d *Dispatcher, handler func(context.Context, T) error) error {
	eventType, prototypeType, newTyped, err := bindingSpec[T]()
	if err != nil {
		return err
	}
	if d == nil || handler == nil {
		return ErrInvalidEventBinding
	}

	binding, exists := d.bindings[eventType]
	// Conflict detection: reject if the same event type name was already bound
	// to a different concrete Go type.
	if exists && binding != nil {
		if binding.prototypeType != prototypeType {
			return fmt.Errorf(
				"%w: eventType=%s existing=%s new=%s",
				ErrEventTypeConflict,
				eventType,
				binding.prototypeType,
				prototypeType,
			)
		}
		if binding.handler != nil {
			return fmt.Errorf(
				"%w: eventType=%s",
				ErrEventHandlerConflict,
				eventType,
			)
		}
	} else {
		binding = &eventBinding{
			prototypeType: prototypeType,
			newEvent: func() Event {
				return newTyped()
			},
		}
	}

	binding.direct = func(ctx context.Context, payload []byte) error {
		typed := newTyped()
		if err := typed.UnmarshalPayload(payload); err != nil {
			return err
		}
		return filterDiscardErrors(handler(ctx, typed))
	}

	// Wrap the user's typed handler in a closure that performs the
	// Event → T type assertion before delegating, skipping reflection when
	// middleware left the decoded event instance untouched.
	binding.handler = func(ctx context.Context, eventCtx *EventContext) error {
		if eventCtx == nil || eventCtx.Event == nil {
			return ErrNilEvent
		}
		if eventCtx.Event != eventCtx.orig && isNilValue(eventCtx.Event) {
			return ErrNilEvent
		}
		typed, ok := eventCtx.Event.(T)
		if !ok {
			return fmt.Errorf(
				"%w: handler expects %s but got %T",
				ErrInvalidEventBinding,
				prototypeType,
				eventCtx.Event,
			)
		}
		return handler(ctx, typed)
	}
	binding.chain = composeEventMiddleware(d.middlewares, binding.handler)
	d.bindings[eventType] = binding
	return nil
}

// SetFallback registers a fallback handler for events with no registered typed handler.
func (d *Dispatcher) SetFallback(fb FallbackHandler) {
	d.fallback = fb
}

func composeEventMiddleware(middlewares []Middleware, final Next) Next {
	chain := final
	for i := len(middlewares) - 1; i >= 0; i-- {
		middleware := middlewares[i]
		next := chain
		chain = func(ctx context.Context, eventCtx *EventContext) error {
			return middleware.Handle(ctx, eventCtx, next)
		}
	}
	return chain
}

// filterDiscardErrors treats any error containing an explicitly discarded
// branch as fully discardable, including wrapped and joined errors.
func filterDiscardErrors(err error) error {
	if err != nil && IsDiscard(err) {
		return nil
	}
	return err
}

func bindingSpec[T Event]() (string, reflect.Type, func() T, error) {
	eventType := reflect.TypeFor[T]()
	// Enforce the generic constraint: T must be a pointer-to-struct so that
	// reflect.New can instantiate a concrete prototype.
	if eventType.Kind() != reflect.Pointer ||
		eventType.Elem().Kind() != reflect.Struct {
		return "", nil, nil, ErrInvalidEventBinding
	}

	elemType := eventType.Elem()
	prototype := reflect.New(elemType).Interface().(T)
	derivedEventType := prototype.EventType()
	if derivedEventType == "" {
		return "", nil, nil, ErrEventTypeRequired
	}

	return derivedEventType, eventType, func() T {
		return reflect.New(elemType).Interface().(T)
	}, nil
}
