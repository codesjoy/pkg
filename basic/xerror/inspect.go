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

	"google.golang.org/genproto/googleapis/rpc/code"
)

// IsCode reports whether the first CodeCarrier in err's tree carries target.
func IsCode(err error, target code.Code) bool {
	carrier, ok := asCarrier[CodeCarrier](err)
	return ok && carrier.Code() == target
}

// IsReason compares the first ReasonCarrier's reason and domain with target.
func IsReason(err error, target Reason) bool {
	if isNilCarrier(target) {
		return false
	}

	carrier, ok := asCarrier[ReasonCarrier](err)
	if !ok {
		return false
	}

	return carrier.Reason() == target.Reason() && carrier.Domain() == target.Domain()
}

// CodeOf returns the canonical code of the first CodeCarrier in err's tree.
func CodeOf(err error) (code.Code, bool) {
	carrier, ok := asCarrier[CodeCarrier](err)
	if !ok {
		return code.Code_UNKNOWN, false
	}
	return carrier.Code(), true
}

// ReasonOf returns the first ReasonCarrier's reason, domain and a metadata copy.
// An empty reason on that carrier is not a match, even if a deeper one is set.
func ReasonOf(err error) (reason string, domain string, metadata map[string]string, ok bool) {
	carrier, ok := asCarrier[ReasonCarrier](err)
	if !ok {
		return "", "", nil, false
	}
	reason = carrier.Reason()
	if reason == "" {
		return "", "", nil, false
	}
	domain = carrier.Domain()
	metadata = carrier.Metadata()
	if _, own := carrier.(*Error); !own {
		// Only Error.Metadata guarantees a defensive copy.
		metadata = snapshotMetadata(metadata)
	}
	return reason, domain, metadata, true
}

// asCarrier follows errors.As order, including stopping at a typed-nil match.
// Only the fallback needs an addressable (escaping) target.
func asCarrier[T any](err error) (T, bool) {
	var zero T
	for err != nil {
		if carrier, ok := err.(T); ok {
			return carrier, validCarrier(carrier)
		}
		switch w := err.(type) {
		case interface{ As(any) bool }, interface{ Unwrap() []error }:
			var target T
			ok := errors.As(err, &target)
			return target, ok && validCarrier(target)
		case interface{ Unwrap() error }:
			err = w.Unwrap()
		default:
			return zero, false
		}
	}
	return zero, false
}

func validCarrier(carrier any) bool {
	if e, ok := carrier.(*Error); ok {
		return e != nil
	}
	return !isNilCarrier(carrier)
}
