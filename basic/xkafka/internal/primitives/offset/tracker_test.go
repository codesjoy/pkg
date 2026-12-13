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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrackerOutOfOrder(t *testing.T) {
	t.Parallel()

	tracker := NewTracker()
	tracker.Observe(10)
	tracker.Observe(11)
	tracker.Observe(12)

	next, advanced := tracker.MarkDone(11)
	require.False(t, advanced)
	require.Equal(t, int64(0), next)

	next, advanced = tracker.MarkDone(10)
	require.True(t, advanced)
	require.Equal(t, int64(12), next)

	next, advanced = tracker.MarkDone(12)
	require.True(t, advanced)
	require.Equal(t, int64(13), next)
}

func TestTrackerSingleMessage(t *testing.T) {
	t.Parallel()

	tracker := NewTracker()
	tracker.Observe(5)

	next, advanced := tracker.MarkDone(5)
	require.True(t, advanced)
	require.Equal(t, int64(6), next)
}

func TestTrackerNonContiguousCompactedOrTransactionalGaps(t *testing.T) {
	t.Parallel()

	tracker := NewTracker()
	// Simulate offsets 11 and 13..14 missing due to log compaction / transaction markers.
	tracker.Observe(10)
	tracker.Observe(12)
	tracker.Observe(15)

	// Out-of-order completion of 12 must not advance past 10.
	next, advanced := tracker.MarkDone(12)
	require.False(t, advanced)
	require.Equal(t, int64(0), next)

	// Completing 10 advances across both 10 and already-completed 12 despite gap at 11.
	next, advanced = tracker.MarkDone(10)
	require.True(t, advanced)
	require.Equal(t, int64(13), next)

	// Completing 15 advances across gap 13..14 to 16.
	next, advanced = tracker.MarkDone(15)
	require.True(t, advanced)
	require.Equal(t, int64(16), next)

	// Stale duplicate completion is ignored.
	next, advanced = tracker.MarkDone(12)
	require.False(t, advanced)
	require.Equal(t, int64(0), next)
}

func TestTrackerAutoShrinksAfterBacklogDrain(t *testing.T) {
	t.Parallel()

	tracker := NewTracker()
	const backlog = 2048

	for i := int64(0); i < backlog; i++ {
		tracker.Observe(i)
	}
	require.Greater(t, len(tracker.buf), maxRetainedRingCap)

	// Complete 1..backlog-1 while 0 is blocked.
	for i := int64(1); i < backlog; i++ {
		_, advanced := tracker.MarkDone(i)
		require.False(t, advanced)
	}

	// Unblock 0: entire backlog drains and ring buffer shrinks back to initial capacity.
	next, advanced := tracker.MarkDone(0)
	require.True(t, advanced)
	require.Equal(t, int64(backlog), next)
	require.Equal(t, initialRingCap, len(tracker.buf))
}

func TestTrackerEdgeCasesRewindAndNil(t *testing.T) {
	t.Parallel()

	var nilTracker *Tracker
	nilTracker.Observe(1)
	next, advanced := nilTracker.MarkDone(1)
	require.False(t, advanced)
	require.Zero(t, next)

	// MarkDone without prior Observe.
	direct := NewTracker()
	next, advanced = direct.MarkDone(5)
	require.True(t, advanced)
	require.Equal(t, int64(6), next)
	// Duplicate MarkDone below committedTo is ignored.
	next, advanced = direct.MarkDone(5)
	require.False(t, advanced)
	require.Zero(t, next)

	// Duplicate Observe, rewind Observe, and implicit out-of-order MarkDone.
	rewound := NewTracker()
	rewound.Observe(12)
	rewound.Observe(12) // duplicate
	rewound.Observe(10) // rewind insert before head
	rewound.Observe(11) // middle insert

	// MarkDone for unseen 13 beyond window + unseen 9 before head.
	_, advanced = rewound.MarkDone(13)
	require.False(t, advanced)
	next, advanced = rewound.MarkDone(9)
	require.True(t, advanced)
	require.Equal(t, int64(10), next)

	_, advanced = rewound.MarkDone(11)
	require.False(t, advanced)
	_, advanced = rewound.MarkDone(12)
	require.False(t, advanced)
	next, advanced = rewound.MarkDone(10)
	require.True(t, advanced)
	require.Equal(t, int64(14), next)
}

func BenchmarkTrackerInOrder(b *testing.B) {
	tracker := NewTracker()
	b.ReportAllocs()
	var off int64
	for b.Loop() {
		tracker.Observe(off)
		_, _ = tracker.MarkDone(off)
		off++
	}
}

func BenchmarkTrackerOutOfOrderWindow32(b *testing.B) {
	tracker := NewTracker()
	b.ReportAllocs()
	var base int64
	for b.Loop() {
		for i := int64(0); i < 32; i++ {
			tracker.Observe(base + i)
		}
		for i := int64(31); i >= 0; i-- {
			_, _ = tracker.MarkDone(base + i)
		}
		base += 32
	}
}
