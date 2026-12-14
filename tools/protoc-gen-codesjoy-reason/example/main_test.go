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

package main

import (
	"testing"

	"google.golang.org/genproto/googleapis/rpc/code"

	userv1 "github.com/codesjoy/pkg/tools/protoc-gen-codesjoy-reason/example/protogen/codesjoy/example/user/v1"
)

func TestGeneratedReason(t *testing.T) {
	for _, tc := range []struct {
		value  userv1.UserReason
		reason string
		code   code.Code
	}{
		{userv1.UserReason_USER_REASON_NOT_FOUND, "USER_REASON_NOT_FOUND", code.Code_NOT_FOUND},
		{userv1.UserReason(12345), "", code.Code_OK},
	} {
		r := tc.value
		if r.Reason() != tc.reason || r.Domain() != "codesjoy.example.user.v1" ||
			r.Code() != tc.code {
			t.Errorf("unexpected mapping for %d: %q %q %v", r, r.Reason(), r.Domain(), r.Code())
		}
	}
}

func BenchmarkGeneratedReason(b *testing.B) {
	for _, tc := range []struct {
		name  string
		value userv1.UserReason
	}{
		{"Known", userv1.UserReason_USER_REASON_NOT_FOUND},
		{"Unknown", userv1.UserReason(12345)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				tc.value.Reason()
				tc.value.Domain()
				tc.value.Code()
			}
		})
	}
}
