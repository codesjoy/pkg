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

package xsync

import (
	"errors"
	"sync"
)

const minUnboundedCap = 16

// ErrQueueClosed indicates the queue cannot accept new items.
var ErrQueueClosed = errors.New("xsync: queue closed")

// Unbounded is a generic, goroutine-safe FIFO queue with unbounded capacity.
//
// It uses a power-of-two ring buffer with adaptive shrinking so steady-state
// operations avoid allocations while burst memory is reclaimed as items drain.
type Unbounded[T any] struct {
	mu       sync.Mutex
	notEmpty *sync.Cond
	buf      []T
	head     int
	tail     int
	count    int
	waiters  int
	closed   bool
}

// NewUnbounded returns a new, ready-to-use Unbounded queue.
func NewUnbounded[T any]() *Unbounded[T] {
	q := &Unbounded[T]{}
	q.notEmpty = sync.NewCond(&q.mu)
	return q
}

// Put appends v to the queue.
// It returns ErrQueueClosed when the queue has been closed.
func (q *Unbounded[T]) Put(v T) error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return ErrQueueClosed
	}

	if q.count == len(q.buf) {
		q.grow()
	}
	q.buf[q.tail] = v
	q.tail = (q.tail + 1) & (len(q.buf) - 1)
	q.count++
	hasWaiters := q.waiters > 0
	q.mu.Unlock()

	if hasWaiters {
		q.notEmpty.Signal()
	}
	return nil
}

// Get pops and returns the oldest queued value.
// It blocks while the queue is empty and open.
// It returns ok=false only when the queue is closed and drained.
func (q *Unbounded[T]) Get() (v T, ok bool) {
	q.mu.Lock()
	for q.count == 0 && !q.closed {
		q.waiters++
		q.notEmpty.Wait()
		q.waiters--
	}

	if q.count == 0 {
		q.mu.Unlock()
		var zero T
		return zero, false
	}

	v = q.popFront()
	q.mu.Unlock()
	return v, true
}

// TryGet pops and returns the oldest queued value without blocking.
func (q *Unbounded[T]) TryGet() (v T, ok bool) {
	q.mu.Lock()
	if q.count == 0 {
		q.mu.Unlock()
		var zero T
		return zero, false
	}

	v = q.popFront()
	q.mu.Unlock()
	return v, true
}

// Close marks the queue as closed.
// Close is idempotent.
func (q *Unbounded[T]) Close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	if q.count == 0 {
		q.buf = nil
		q.head = 0
		q.tail = 0
	}
	hasWaiters := q.waiters > 0
	q.mu.Unlock()

	if hasWaiters {
		q.notEmpty.Broadcast()
	}
}

// Len returns the current number of queued items.
func (q *Unbounded[T]) Len() int {
	q.mu.Lock()
	n := q.count
	q.mu.Unlock()
	return n
}

func (q *Unbounded[T]) popFront() T {
	v := q.buf[q.head]
	var zero T
	q.buf[q.head] = zero
	q.head = (q.head + 1) & (len(q.buf) - 1)
	q.count--

	if q.count == 0 {
		if q.closed {
			q.buf = nil
		}
		q.head = 0
		q.tail = 0
		return v
	}

	if len(q.buf) > minUnboundedCap && q.count <= len(q.buf)>>2 {
		q.resize(len(q.buf) >> 1)
	}
	return v
}

func (q *Unbounded[T]) grow() {
	newCap := minUnboundedCap
	if len(q.buf) >= minUnboundedCap {
		newCap = len(q.buf) << 1
	}
	q.resize(newCap)
}

func (q *Unbounded[T]) resize(newCap int) {
	newBuf := make([]T, newCap)
	if q.count > 0 {
		if q.head < q.tail {
			copy(newBuf, q.buf[q.head:q.tail])
		} else {
			n := copy(newBuf, q.buf[q.head:])
			copy(newBuf[n:], q.buf[:q.tail])
		}
	}
	q.buf = newBuf
	q.head = 0
	q.tail = q.count & (newCap - 1)
}
