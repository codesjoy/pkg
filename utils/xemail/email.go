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

// Package xemail validates email address format.
//
// It validates syntax only (ASCII-focused), not mailbox deliverability.
package xemail

const (
	charAlpha  uint8 = 1 << iota // [a-zA-Z]
	charDomain                   // [a-zA-Z0-9-]
	charLocal                    // [a-zA-Z0-9_%+-]
)

var emailCharTable = initEmailCharTable()

func initEmailCharTable() [256]uint8 {
	var table [256]uint8
	for c := byte('a'); c <= 'z'; c++ {
		table[c] = charAlpha | charDomain | charLocal
	}
	for c := byte('A'); c <= 'Z'; c++ {
		table[c] = charAlpha | charDomain | charLocal
	}
	for c := byte('0'); c <= '9'; c++ {
		table[c] = charDomain | charLocal
	}
	table['-'] = charDomain | charLocal
	table['_'] = charLocal
	table['%'] = charLocal
	table['+'] = charLocal
	return table
}

// IsValidEmail reports whether email matches the package syntax rules.
//
// Accepted syntax is equivalent to:
// ^[a-zA-Z0-9_%+\-]+(?:\.[a-zA-Z0-9_%+\-]+)*@(?:[a-zA-Z0-9](?:[a-zA-Z0-9\-]*[a-zA-Z0-9])?\.)+[a-zA-Z]{2,}$
func IsValidEmail(email string) bool {
	n := len(email)
	// Minimum valid address is "a@b.co" (6 bytes).
	if n < 6 {
		return false
	}

	i := 0
	segLen := 0
	for ; i < n; i++ {
		c := email[i]
		if emailCharTable[c]&charLocal != 0 {
			segLen++
			continue
		}
		if c == '.' {
			if segLen == 0 {
				return false
			}
			segLen = 0
			continue
		}
		if c == '@' {
			break
		}
		return false
	}

	// Reject empty/trailing-dot local part, missing '@', or domain shorter than "b.co" (4 bytes).
	if segLen == 0 || i >= n-4 {
		return false
	}

	i++ // advance past '@'
	labelLen := 0
	hasDot := false
	allAlpha := true

	for ; i < n; i++ {
		c := email[i]
		mask := emailCharTable[c]
		if mask&charDomain != 0 {
			if labelLen == 0 && c == '-' {
				return false
			}
			if mask&charAlpha == 0 {
				allAlpha = false
			}
			labelLen++
			continue
		}
		if c == '.' {
			if labelLen == 0 || email[i-1] == '-' {
				return false
			}
			hasDot = true
			labelLen = 0
			allAlpha = true
			continue
		}
		return false
	}

	return hasDot && labelLen >= 2 && allAlpha
}
