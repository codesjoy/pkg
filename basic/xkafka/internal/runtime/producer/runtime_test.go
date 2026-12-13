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

package producer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/codesjoy/pkg/basic/xkafka/middleware/produce"
)

type traceCtxKey struct{}

func TestRuntimeSubmitPreservesCallerContextValuesAndWorkerIndex(t *testing.T) {
	t.Parallel()

	var (
		gotVal    any
		gotWorker int
	)

	rt, err := NewRuntime(Config{
		Mode:        DispatchModeParallel,
		WorkerCount: 3,
		QueueSize:   8,
		Execute: func(ctx context.Context, msg *produce.Message, worker int) (*produce.Result, error) {
			gotVal = ctx.Value(traceCtxKey{})
			gotWorker = worker
			return &produce.Result{Topic: msg.Topic, Offset: 1}, nil
		},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, rt.Close()) }()

	// Cancel callerCtx immediately after Submit returns to ensure queued execution
	// preserves context values without inheriting caller enqueue cancellation.
	callerCtx, cancel := context.WithCancel(
		context.WithValue(context.Background(), traceCtxKey{}, "trace-123"),
	)
	fut1, err := rt.Submit(callerCtx, &produce.Message{Topic: "orders", Value: []byte("1")})
	require.NoError(t, err)
	cancel()

	res1, err := fut1.Await(context.Background())
	require.NoError(t, err)
	require.NotNil(t, res1)
	require.Equal(t, "trace-123", gotVal)
	require.Equal(t, 0, gotWorker)

	fut2, err := rt.Submit(
		context.Background(),
		&produce.Message{Topic: "orders", Value: []byte("2")},
	)
	require.NoError(t, err)
	_, err = fut2.Await(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, gotWorker)
}

func TestRuntimeConcurrentSubmitAndCloseNeverDeadlocksFutures(t *testing.T) {
	t.Parallel()

	closedErr := errors.New("runtime closed")

	for round := 0; round < 20; round++ {
		rt, err := NewRuntime(Config{
			Mode:       DispatchModeKeySharded,
			ShardCount: 4,
			QueueSize:  2,
			ClosedErr:  closedErr,
			Execute: func(ctx context.Context, msg *produce.Message, _ int) (*produce.Result, error) {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(200 * time.Microsecond):
					return &produce.Result{Topic: msg.Topic}, nil
				}
			},
		})
		require.NoError(t, err)

		var (
			mu      sync.Mutex
			futures []*Future
			wg      sync.WaitGroup
		)

		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					fut, submitErr := rt.Submit(
						context.Background(),
						&produce.Message{
							Topic: "orders",
							Key:   []byte{byte(id)},
							Value: []byte("v"),
						},
					)
					if submitErr == nil {
						mu.Lock()
						futures = append(futures, fut)
						mu.Unlock()
					}
				}
			}(g)
		}

		time.Sleep(time.Millisecond)
		require.NoError(t, rt.Close())
		wg.Wait()

		awaitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		for _, fut := range futures {
			res, futErr := fut.Await(awaitCtx)
			if futErr != nil {
				require.ErrorIs(t, futErr, closedErr)
			} else {
				require.NotNil(t, res)
			}
		}
		cancel()
	}
}
