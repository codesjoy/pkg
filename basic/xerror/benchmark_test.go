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

package xerror

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/code"
)

func BenchmarkConstruct(b *testing.B) {
	cause := errors.New("missing")
	r := &testReason{"NOT_FOUND", "user.v1", code.Code_NOT_FOUND}
	for _, tc := range []struct {
		name     string
		newError func() *Error
	}{
		{"New", func() *Error { return New(code.Code_NOT_FOUND, "get") }},
		{"Wrap", func() *Error { return Wrap(cause, code.Code_NOT_FOUND, "get") }},
		{"NewWithReason", func() *Error { return NewWithReason(r, "get", nil) }},
		{"WrapWithReason", func() *Error { return WrapWithReason(cause, r, "get", nil) }},
		{"NotFound", func() *Error { return NotFound("get") }},
		{"WrapNotFound", func() *Error { return WrapNotFound(cause, "get") }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				tc.newError()
			}
		})
	}
}

func BenchmarkInspect(b *testing.B) {
	base := NewWithReason(valueReason(1), "get", nil)
	miss := errors.New("missing")
	var deep error = base
	for range 16 {
		deep = fmt.Errorf("context: %w", deep)
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"Direct", base},
		{"Wrap", fmt.Errorf("service: %w", base)},
		{"Wrap16", deep},
		{"External", valueReason(1)},
		{"Miss", miss},
		{"Join", errors.Join(miss, base)},
		{"As", &asWrapper{match: base}},
	} {
		b.Run("CodeOf/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				CodeOf(tc.err)
			}
		})
		b.Run("IsCode/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				IsCode(tc.err, code.Code_NOT_FOUND)
			}
		})
		b.Run("ReasonOf/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ReasonOf(tc.err)
			}
		})
		b.Run("IsReason/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				IsReason(tc.err, valueReason(1))
			}
		})
	}
}

func BenchmarkMetadata(b *testing.B) {
	for _, tc := range []struct {
		name           string
		size, capacity int
	}{
		{"Nil", 0, -1},
		{"Empty", 0, 0},
		{"1", 1, 1},
		{"4", 4, 4},
		{"16", 16, 16},
		{"64", 64, 64},
		{"Sparse", 4, 4096},
	} {
		var meta map[string]string
		if tc.capacity >= 0 {
			meta = make(map[string]string, tc.capacity)
			for i := range tc.size {
				meta[strconv.Itoa(i)] = "value"
			}
		}
		err := NewWithReason(valueReason(1), "get", meta)
		b.Run("NewWithReason/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				NewWithReason(valueReason(1), "get", meta)
			}
		})
		b.Run("ReasonOf/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ReasonOf(err)
			}
		})
	}
}

func BenchmarkError(b *testing.B) {
	for _, depth := range []int{0, 1, 4, 16, 64, 256} {
		err := NotFound("missing")
		for range depth {
			err = WrapInternal(err, "context")
		}
		benchmarkFormat(b, "Depth"+strconv.Itoa(depth), err)
	}
	cause := errors.New("missing")
	benchmarkFormat(b, "External", WrapInternal(cause, "context"))
	benchmarkFormat(b, "Code", NotFound(""))
	empty, mixed := WrapInternal(cause, ""), WrapInternal(cause, "")
	for range 16 {
		empty = WrapInternal(empty, "")
		mixed = WrapInternal(WrapInternal(mixed, "context"), "")
	}
	benchmarkFormat(b, "Empty", empty)
	benchmarkFormat(b, "Mixed", mixed)
}

func benchmarkFormat(b *testing.B, name string, err *Error) {
	b.Run(name, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = err.Error()
		}
	})
}
