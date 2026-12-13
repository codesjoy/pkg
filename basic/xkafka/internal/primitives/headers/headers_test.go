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

package headers

import (
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
)

func TestEqualFoldBytes(t *testing.T) {
	t.Parallel()

	require.True(t, EqualFoldBytes([]byte("traceparent"), "traceparent"))
	require.True(t, EqualFoldBytes([]byte("TraceParent"), "traceparent"))
	require.True(t, EqualFoldBytes([]byte("X-Request-ID"), "x-request-id"))
	require.False(t, EqualFoldBytes([]byte("traceparent"), "tracestate"))
	require.False(t, EqualFoldBytes([]byte("short"), "longer"))
	require.True(t, EqualFoldBytes([]byte("Ünicode"), "ünicode"))
}

func TestCarriers(t *testing.T) {
	t.Parallel()

	ptrHeaders := []*sarama.RecordHeader{
		nil,
		{Key: []byte("TraceParent"), Value: []byte("v1")},
	}
	pc := &PtrCarrier{Headers: &ptrHeaders}
	require.Equal(t, "v1", pc.Get("traceparent"))
	pc.Set("traceparent", "v2")
	pc.Set("tracestate", "s1")
	require.Equal(t, "v2", pc.Get("TRACEPARENT"))
	require.Equal(t, []string{"traceparent", "tracestate"}, pc.Keys())

	valHeaders := []sarama.RecordHeader{
		{Key: []byte("TraceParent"), Value: []byte("v1")},
	}
	vc := &ValueCarrier{Headers: &valHeaders}
	require.Equal(t, "v1", vc.Get("traceparent"))
	vc.Set("traceparent", "v2")
	vc.Set("tracestate", "s1")
	require.Equal(t, "v2", vc.Get("TRACEPARENT"))
	require.Equal(t, []string{"traceparent", "tracestate"}, vc.Keys())
}

func BenchmarkEqualFoldBytes(b *testing.B) {
	keyBytes := []byte("TraceParent")
	b.ReportAllocs()
	for b.Loop() {
		if !EqualFoldBytes(keyBytes, "traceparent") {
			b.Fatal("expected match")
		}
	}
}
