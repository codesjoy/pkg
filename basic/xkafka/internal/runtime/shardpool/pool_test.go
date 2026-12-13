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

package shardpool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPoolDrainProcessesAllQueuedItems(t *testing.T) {
	t.Parallel()

	var processed atomic.Int32
	pool := New(context.Background(), 4, 16, func(_ context.Context, v int) error {
		time.Sleep(time.Millisecond)
		processed.Add(int32(v))
		return nil
	})

	for i := 0; i < 16; i++ {
		require.NoError(t, pool.Enqueue(i%4, 1))
	}

	pool.Drain()
	require.NoError(t, pool.FatalErr())
	require.Equal(t, int32(16), processed.Load())
}

func TestPoolAbortStopsWorkersAndPreservesFirstFatalError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("fatal shard error")
	pool := New(context.Background(), 2, 8, func(_ context.Context, v int) error {
		if v == 1 {
			return wantErr
		}
		return nil
	})
	defer pool.Shutdown()

	require.NoError(t, pool.Enqueue(0, 1))
	require.Eventually(t, func() bool {
		return errors.Is(pool.FatalErr(), wantErr)
	}, time.Second, time.Millisecond)

	pool.Abort(errors.New("secondary error"))
	require.ErrorIs(t, pool.FatalErr(), wantErr)
}

func BenchmarkPoolEnqueueDrain(b *testing.B) {
	pool := New(context.Background(), 8, 1024, func(_ context.Context, _ int) error {
		return nil
	})
	defer pool.Shutdown()

	b.ReportAllocs()
	i := 0
	for b.Loop() {
		_ = pool.Enqueue(i&7, i)
		i++
	}
}
