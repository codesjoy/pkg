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

package backoff

import (
	"context"
	"math"
	"time"
)

// Exponential returns exponential backoff for attempt >= 1 in O(1) time.
func Exponential(initial, maxBackoff time.Duration, multiplier float64, attempt int) time.Duration {
	if attempt <= 1 {
		return initial
	}
	if initial >= maxBackoff || multiplier <= 1 {
		if initial > maxBackoff {
			return maxBackoff
		}
		return initial
	}

	factor := math.Pow(multiplier, float64(attempt-1))
	if math.IsInf(factor, 0) || math.IsNaN(factor) {
		return maxBackoff
	}

	delay := float64(initial) * factor
	if math.IsInf(delay, 0) || math.IsNaN(delay) || delay >= float64(maxBackoff) ||
		delay >= float64(math.MaxInt64) {
		return maxBackoff
	}

	out := time.Duration(delay)
	if out > maxBackoff {
		return maxBackoff
	}
	return out
}

// Wait sleeps for backoff duration or returns on context cancellation.
func Wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}

	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
