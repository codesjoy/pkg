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

package offset

import "sync"

const (
	initialRingCap     = 64
	maxRetainedRingCap = 1024
)

type trackedOffset struct {
	offset int64
	done   bool
}

// Tracker tracks observed/done offsets in a monotonic ring buffer and advances
// only contiguous completed prefixes, supporting non-contiguous offset gaps
// (such as compacted or transactional Kafka topics) and automatic memory shrinking.
type Tracker struct {
	mu sync.Mutex

	buf          []trackedOffset
	head         int
	count        int
	committedTo  int64
	hasCommitted bool
}

// NewTracker creates a tracker for one ordered partition stream.
func NewTracker() *Tracker {
	return &Tracker{
		buf: make([]trackedOffset, initialRingCap),
	}
}

// Observe records one consumed offset in partition order.
func (t *Tracker) Observe(offset int64) {
	if t == nil {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.ensureBuf()

	// Fast path: offsets arrive in strictly increasing order per partition.
	if t.count == 0 || offset > t.at(t.count-1).offset {
		t.pushBack(trackedOffset{offset: offset})
		return
	}

	// Slow path: duplicate or rewound offset.
	idx, found := t.search(offset)
	if found {
		return
	}
	t.insertAt(idx, trackedOffset{offset: offset})
}

// MarkDone marks one processed offset and returns next commit/save offset when advanced.
func (t *Tracker) MarkDone(offset int64) (int64, bool) {
	if t == nil {
		return 0, false
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.ensureBuf()

	if t.count == 0 {
		if t.hasCommitted && offset < t.committedTo {
			return 0, false
		}
		next := offset + 1
		t.committedTo = next
		t.hasCommitted = true
		return next, true
	}

	mask := len(t.buf) - 1
	headIdx := t.head & mask

	// Fast path: in-order completion at the head of the window.
	if t.buf[headIdx].offset == offset {
		t.buf[headIdx].done = true
		return t.advanceHead()
	}

	// Ignore stale duplicate completions prior to current window head.
	if offset < t.buf[headIdx].offset {
		if t.hasCommitted && offset < t.committedTo {
			return 0, false
		}
		t.insertAt(0, trackedOffset{offset: offset, done: true})
		return t.advanceHead()
	}

	// Out-of-order completion within or beyond observed window.
	idx, found := t.search(offset)
	if found {
		t.buf[(t.head+idx)&mask].done = true
	} else {
		t.insertAt(idx, trackedOffset{offset: offset, done: true})
	}

	if !t.buf[t.head&mask].done {
		return 0, false
	}
	return t.advanceHead()
}

func (t *Tracker) ensureBuf() {
	if len(t.buf) == 0 {
		t.buf = make([]trackedOffset, initialRingCap)
	}
}

func (t *Tracker) at(logicalIdx int) trackedOffset {
	return t.buf[(t.head+logicalIdx)&(len(t.buf)-1)]
}

func (t *Tracker) search(offset int64) (int, bool) {
	mask := len(t.buf) - 1
	lo, hi := 0, t.count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		midOffset := t.buf[(t.head+mid)&mask].offset
		if midOffset < offset {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < t.count && t.buf[(t.head+lo)&mask].offset == offset {
		return lo, true
	}
	return lo, false
}

func (t *Tracker) pushBack(item trackedOffset) {
	if t.count == len(t.buf) {
		t.grow()
	}
	mask := len(t.buf) - 1
	t.buf[(t.head+t.count)&mask] = item
	t.count++
}

func (t *Tracker) insertAt(logicalIdx int, item trackedOffset) {
	if logicalIdx == t.count {
		t.pushBack(item)
		return
	}
	if t.count == len(t.buf) {
		t.grow()
	}
	mask := len(t.buf) - 1
	for i := t.count; i > logicalIdx; i-- {
		t.buf[(t.head+i)&mask] = t.buf[(t.head+i-1)&mask]
	}
	t.buf[(t.head+logicalIdx)&mask] = item
	t.count++
}

func (t *Tracker) grow() {
	newCap := len(t.buf) * 2
	if newCap < initialRingCap {
		newCap = initialRingCap
	}
	nextBuf := make([]trackedOffset, newCap)
	mask := len(t.buf) - 1
	for i := 0; i < t.count; i++ {
		nextBuf[i] = t.buf[(t.head+i)&mask]
	}
	t.buf = nextBuf
	t.head = 0
}

func (t *Tracker) advanceHead() (int64, bool) {
	mask := len(t.buf) - 1
	var lastDone int64
	advanced := false

	for t.count > 0 {
		idx := t.head & mask
		if !t.buf[idx].done {
			break
		}
		lastDone = t.buf[idx].offset
		t.buf[idx] = trackedOffset{}
		t.head = (t.head + 1) & mask
		t.count--
		advanced = true
	}

	if t.count == 0 {
		t.head = 0
		if len(t.buf) > maxRetainedRingCap {
			t.buf = make([]trackedOffset, initialRingCap)
		}
	}

	if !advanced {
		return 0, false
	}

	next := lastDone + 1
	t.committedTo = next
	t.hasCommitted = true
	return next, true
}
