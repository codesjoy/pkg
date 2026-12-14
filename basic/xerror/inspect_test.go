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
	"sync"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/code"
)

type testCodeCarrier struct {
	code code.Code
}

func (e *testCodeCarrier) Error() string   { return "code carrier" }
func (e *testCodeCarrier) Code() code.Code { return e.code }

type testReasonCarrier struct {
	reason   string
	domain   string
	metadata map[string]string
}

func (e *testReasonCarrier) Error() string               { return "reason carrier" }
func (e *testReasonCarrier) Reason() string              { return e.reason }
func (e *testReasonCarrier) Domain() string              { return e.domain }
func (e *testReasonCarrier) Metadata() map[string]string { return e.metadata }

func TestIsCode(t *testing.T) {
	base := Wrap(errors.New("boom"), code.Code_INTERNAL, "")
	wrapped := fmt.Errorf("wrapped: %w", base)

	if !IsCode(wrapped, code.Code_INTERNAL) {
		t.Fatal("expected IsCode to match internal code")
	}
	if IsCode(wrapped, code.Code_NOT_FOUND) {
		t.Fatal("expected IsCode to reject non-matching code")
	}
	if IsCode(errors.New("standard error"), code.Code_INTERNAL) {
		t.Fatal("expected IsCode to reject non-xerror")
	}
}

func TestIsReason(t *testing.T) {
	target := &testReason{
		reason: "USER_EXISTS",
		domain: "user.v1",
		code:   code.Code_ALREADY_EXISTS,
	}
	nonMatch := &testReason{
		reason: "USER_NOT_FOUND",
		domain: "user.v1",
		code:   code.Code_NOT_FOUND,
	}

	base := WrapWithReason(errors.New("boom"), target, "", nil)
	wrapped := fmt.Errorf("wrapped: %w", base)

	if !IsReason(wrapped, target) {
		t.Fatal("expected IsReason to match target reason")
	}
	if IsReason(wrapped, nonMatch) {
		t.Fatal("expected IsReason to reject non-matching reason")
	}
	if IsReason(wrapped, nil) {
		t.Fatal("expected IsReason to reject nil target")
	}
	if IsReason(errors.New("standard error"), target) {
		t.Fatal("expected IsReason to reject non-xerror")
	}

	var typedNilTarget *testReason
	var typedNilReason Reason = typedNilTarget
	if IsReason(wrapped, typedNilReason) {
		t.Fatal("expected IsReason to reject typed-nil target")
	}
}

func TestCodeOf(t *testing.T) {
	base := Wrap(errors.New("boom"), code.Code_UNAVAILABLE, "")
	wrapped := fmt.Errorf("wrapped: %w", base)

	gotCode, ok := CodeOf(wrapped)
	if !ok {
		t.Fatal("expected CodeOf to extract code")
	}
	if gotCode != code.Code_UNAVAILABLE {
		t.Fatalf("unexpected code: got %v", gotCode)
	}

	gotCode, ok = CodeOf(errors.New("standard error"))
	if ok {
		t.Fatal("expected CodeOf to fail for non-xerror")
	}
	if gotCode != code.Code_UNKNOWN {
		t.Fatalf("expected unknown for non-xerror, got %v", gotCode)
	}

	var typedNilErr *Error
	var err error = typedNilErr
	gotCode, ok = CodeOf(err)
	if ok {
		t.Fatal("expected CodeOf to fail for typed-nil *Error")
	}
	if gotCode != code.Code_UNKNOWN {
		t.Fatalf("expected unknown for typed-nil *Error, got %v", gotCode)
	}
}

func TestCodeOfCarrier(t *testing.T) {
	carrier := &testCodeCarrier{code: code.Code_NOT_FOUND}
	wrapped := fmt.Errorf("wrapped: %w", carrier)

	gotCode, ok := CodeOf(wrapped)
	if !ok || gotCode != code.Code_NOT_FOUND {
		t.Fatalf("unexpected carrier code: code=%v ok=%v", gotCode, ok)
	}
	if !IsCode(wrapped, code.Code_NOT_FOUND) {
		t.Fatal("expected IsCode to match CodeCarrier")
	}

	var typedNil *testCodeCarrier
	var err error = typedNil
	if _, ok := CodeOf(err); ok {
		t.Fatal("expected CodeOf to reject typed-nil CodeCarrier")
	}
}

func TestReasonOf(t *testing.T) {
	base := WrapWithReason(
		errors.New("boom"),
		&testReason{
			reason: "PAYLOAD_INVALID",
			domain: "api.v1",
			code:   code.Code_INVALID_ARGUMENT,
		},
		"",
		map[string]string{"field": "name"},
	)
	wrapped := fmt.Errorf("wrapped: %w", base)

	reason, domain, metadata, ok := ReasonOf(wrapped)
	if !ok {
		t.Fatal("expected ReasonOf to extract reason")
	}
	if reason != "PAYLOAD_INVALID" || domain != "api.v1" {
		t.Fatalf("unexpected reason payload: reason=%q domain=%q", reason, domain)
	}
	if metadata["field"] != "name" {
		t.Fatalf("unexpected metadata: %#v", metadata)
	}

	metadata["field"] = "mutated"
	_, _, metadata2, ok := ReasonOf(wrapped)
	if !ok {
		t.Fatal("expected ReasonOf to still extract reason after metadata mutation")
	}
	if metadata2["field"] != "name" {
		t.Fatalf("metadata should be returned as defensive copy: %#v", metadata2)
	}

	_, _, _, ok = ReasonOf(New(code.Code_INTERNAL, "internal"))
	if ok {
		t.Fatal("expected ReasonOf to fail for xerror without reason")
	}

	_, _, _, ok = ReasonOf(errors.New("standard error"))
	if ok {
		t.Fatal("expected ReasonOf to fail for non-xerror")
	}
}

func TestReasonOfCarrier(t *testing.T) {
	carrier := &testReasonCarrier{
		reason:   "USER_NOT_FOUND",
		domain:   "user.v1",
		metadata: map[string]string{"user_id": "42"},
	}
	wrapped := fmt.Errorf("wrapped: %w", carrier)
	target := &testReason{
		reason: "USER_NOT_FOUND",
		domain: "user.v1",
		code:   code.Code_NOT_FOUND,
	}

	reason, domain, metadata, ok := ReasonOf(wrapped)
	if !ok || reason != target.Reason() || domain != target.Domain() {
		t.Fatalf(
			"unexpected carrier reason: reason=%q domain=%q ok=%v",
			reason,
			domain,
			ok,
		)
	}
	if !IsReason(wrapped, target) {
		t.Fatal("expected IsReason to match ReasonCarrier")
	}

	metadata["user_id"] = "changed"
	if carrier.metadata["user_id"] != "42" {
		t.Fatalf("carrier metadata was mutated: %#v", carrier.metadata)
	}

	if _, ok := CodeOf(wrapped); ok {
		t.Fatal("reason-only carrier must not satisfy CodeCarrier")
	}
	if _, _, _, ok := ReasonOf(&testCodeCarrier{}); ok {
		t.Fatal("code-only carrier must not satisfy ReasonCarrier")
	}

	var typedNil *testReasonCarrier
	var err error = typedNil
	if _, _, _, ok := ReasonOf(err); ok {
		t.Fatal("expected ReasonOf to reject typed-nil ReasonCarrier")
	}
}

func TestIsCode_TypedNilError(t *testing.T) {
	var typedNilErr *Error
	var err error = typedNilErr

	if IsCode(err, code.Code_UNKNOWN) {
		t.Fatal("expected IsCode to reject typed-nil *Error")
	}
}

// valueReason exercises a non-pointer carrier with enum-like reason methods.
type valueReason int32

func (valueReason) Error() string               { return "missing" }
func (valueReason) Code() code.Code             { return code.Code_NOT_FOUND }
func (valueReason) Reason() string              { return "NOT_FOUND" }
func (valueReason) Domain() string              { return "user.v1" }
func (valueReason) Metadata() map[string]string { return nil }

type asWrapper struct {
	cause error
	match *Error
}

func (w *asWrapper) Error() string { return "custom" }
func (w *asWrapper) Unwrap() error { return w.cause }

func (w *asWrapper) As(target any) bool {
	if w.match == nil {
		return false
	}
	switch p := target.(type) {
	case *CodeCarrier:
		*p = w.match
	case *ReasonCarrier:
		*p = w.match
	default:
		return false
	}
	return true
}

func TestCarrierOrderMatchesErrorsAs(t *testing.T) {
	first := NewWithReason(valueReason(1), "first", nil)
	second := NewWithReason(&testReason{"SECOND", "v2", code.Code_INTERNAL}, "second", nil)
	miss := errors.New("missing")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"miss", fmt.Errorf("wrapped: %w", miss)},
		{"value", valueReason(1)},
		{"outer", WrapWithReason(second, first, "outer", nil)},
		{"custom match before unwrap", fmt.Errorf("wrapped: %w", &asWrapper{second, first})},
		{"custom miss then unwrap", &asWrapper{first, nil}},
		{"join depth first", errors.Join(errors.Join(miss, first), second)},
		{"wrapped join", fmt.Errorf("wrapped: %w", errors.Join(miss, second, first))},
		{"separate carriers", errors.Join(&testCodeCarrier{}, &testReasonCarrier{}, first)},
		{"typed nil first", errors.Join((*Error)(nil), first)},
		{"wrapped typed nil", fmt.Errorf("wrapped: %w", (*Error)(nil))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkCarrier[CodeCarrier](t, tc.err)
			checkCarrier[ReasonCarrier](t, tc.err)
		})
	}
}

func checkCarrier[T comparable](t *testing.T, err error) {
	t.Helper()
	var want T
	ok := errors.As(err, &want) && !isNilCarrier(want)
	got, matched := asCarrier[T](err)
	if matched != ok || (ok && got != want) {
		t.Fatalf("got (%T, %v), want (%T, %v)", got, matched, want, ok)
	}
}

type countingCarrier struct {
	valueReason
	calls int
}

func (c *countingCarrier) Reason() string {
	c.calls++
	return c.valueReason.Reason()
}

func TestReasonOfReadsReasonOnce(t *testing.T) {
	c := &countingCarrier{}
	if reason, _, _, ok := ReasonOf(c); !ok || reason != "NOT_FOUND" || c.calls != 1 {
		t.Fatalf("got reason=%q ok=%v calls=%d, want NOT_FOUND, true, 1", reason, ok, c.calls)
	}
}

func TestClassificationStopsAtFirstCarrier(t *testing.T) {
	inner := NewWithReason(valueReason(1), "missing", nil)
	outer := WrapInternal(inner, "service")
	if IsCode(outer, inner.Code()) || IsReason(outer, inner) {
		t.Fatal("a mismatched code or empty reason must not fall through to the cause")
	}
	if _, _, _, ok := ReasonOf(outer); ok {
		t.Fatal("expected empty outer reason to mask inner reason")
	}
	if !IsReason(outer, &testReason{}) {
		t.Fatal("IsReason should still compare an explicitly empty reason and domain")
	}
	if IsReason(inner, &testReason{reason: inner.Reason(), domain: "different"}) {
		t.Fatal("a matching reason alone is insufficient")
	}
}

type sliceCarrier []string

func (sliceCarrier) Error() string               { return "slice" }
func (sliceCarrier) Code() code.Code             { return code.Code_INTERNAL }
func (sliceCarrier) Reason() string              { return "SLICE" }
func (sliceCarrier) Domain() string              { return "test" }
func (sliceCarrier) Metadata() map[string]string { return nil }

func TestNonComparableCarrier(t *testing.T) {
	var typedNil sliceCarrier
	if NewWithReason(typedNil, "", nil).Code() != code.Code_UNKNOWN ||
		IsReason(sliceCarrier{}, typedNil) {
		t.Fatal("typed-nil reasons must be rejected")
	}
	for _, err := range []error{typedNil, errors.Join(typedNil, sliceCarrier{})} {
		if _, ok := CodeOf(err); ok {
			t.Fatal("accepted typed-nil code carrier")
		}
		if _, _, _, ok := ReasonOf(err); ok {
			t.Fatal("accepted typed-nil reason carrier")
		}
	}
	if !IsCode(sliceCarrier{}, code.Code_INTERNAL) || !IsReason(sliceCarrier{}, sliceCarrier{}) {
		t.Fatal("non-nil slice should match")
	}
}

func TestReasonMetadataSnapshots(t *testing.T) {
	for _, meta := range []map[string]string{nil, {}} {
		err := NewWithReason(valueReason(1), "", meta)
		_, _, got, ok := ReasonOf(err)
		if !ok || (got == nil) != (meta == nil) || (err.Metadata() == nil) != (meta == nil) {
			t.Fatalf("metadata nilness changed: input=%#v output=%#v", meta, got)
		}
	}

	err := NewWithReason(valueReason(1), "", map[string]string{"key": "original"})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, _, got, ok := ReasonOf(err)
			if !ok || got["key"] != "original" {
				t.Error("expected independent snapshots")
				return
			}
			got["key"] = "changed"
		})
	}
	wg.Wait()
	if err.Metadata()["key"] != "original" {
		t.Fatal("snapshot modified the source")
	}
}

func TestSingleChainLookupAllocations(t *testing.T) {
	base := NewWithReason(valueReason(1), "missing", nil)
	miss := errors.New("miss")
	for _, err := range []error{
		base, fmt.Errorf("wrapped: %w", base), valueReason(1),
		miss, fmt.Errorf("wrapped: %w", miss),
	} {
		allocs := testing.AllocsPerRun(100, func() {
			CodeOf(err)
			IsCode(err, code.Code_NOT_FOUND)
			ReasonOf(err)
			IsReason(err, valueReason(1))
		})
		if allocs != 0 {
			t.Errorf("%T: got %v allocations, want none", err, allocs)
		}
	}
}
