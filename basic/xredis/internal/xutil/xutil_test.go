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

package xutil

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type sampleStruct struct {
	name string
}

func TestIsNil(t *testing.T) {
	t.Parallel()

	var nilPtr *sampleStruct
	var nilSlice []int
	var nilMap map[string]int
	var nilFn func()
	var nilCh chan struct{}
	nonNilPtr := &sampleStruct{name: "ok"}

	tests := []struct {
		name string
		val  any
		want bool
	}{
		{name: "untyped nil", val: nil, want: true},
		{name: "typed nil pointer", val: any(nilPtr), want: true},
		{name: "typed nil slice", val: any(nilSlice), want: true},
		{name: "typed nil map", val: any(nilMap), want: true},
		{name: "typed nil func", val: any(nilFn), want: true},
		{name: "typed nil chan", val: any(nilCh), want: true},
		{name: "non-nil pointer", val: any(nonNilPtr), want: false},
		{name: "value struct", val: sampleStruct{}, want: false},
		{name: "primitive int", val: 42, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsNil(tc.val))
		})
	}
}

func TestSleepContext(t *testing.T) {
	t.Parallel()

	t.Run("non-positive delay succeeds when context active", func(t *testing.T) {
		require.NoError(t, SleepContext(context.Background(), 0))
		require.NoError(t, SleepContext(context.Background(), -time.Millisecond))
	})

	t.Run("non-positive delay returns error when context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, SleepContext(ctx, 0), context.Canceled)
	})

	t.Run("positive delay completes", func(t *testing.T) {
		require.NoError(t, SleepContext(context.Background(), 2*time.Millisecond))
	})

	t.Run("positive delay aborts on cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(2 * time.Millisecond)
			cancel()
		}()
		require.ErrorIs(t, SleepContext(ctx, time.Second), context.Canceled)
	})
}
