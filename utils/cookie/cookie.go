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

// Package cookie provides helpers for parsing and formatting HTTP Cookie headers.
package cookie

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

const (
	cookieNameCharBit  uint8 = 1 << iota // RFC 2616 HTTP token character
	cookieValueCharBit                   // Unquoted RFC 6265 cookie-octet without space or comma
)

var cookieCharTable = initCookieCharTable()

func initCookieCharTable() [256]uint8 {
	var table [256]uint8
	for c := 0x21; c < 0x7f; c++ {
		b := byte(c)
		if !isTokenSeparator(b) {
			table[b] |= cookieNameCharBit
		}
		if b != '"' && b != ',' && b != ';' && b != '\\' {
			table[b] |= cookieValueCharBit
		}
	}
	return table
}

func isTokenSeparator(b byte) bool {
	switch b {
	case '(', ')', '<', '>', '@', ',', ';', ':', '\\', '"', '/', '[', ']', '?', '=', '{', '}':
		return true
	default:
		return false
	}
}

// ErrInvalidCookieHeader indicates malformed cookie fragments in a Cookie header.
var ErrInvalidCookieHeader = errors.New("invalid cookie header")

// GetCookie extracts a cookie by name from a raw Cookie header string.
//
// It returns nil, nil when the cookie name does not exist.
// It returns an error when the header contains malformed non-empty cookie fragments.
func GetCookie(rawCookies, name string) (*http.Cookie, error) {
	if name == "" {
		return nil, nil
	}

	for i := 0; i < len(rawCookies); {
		part, next := nextCookiePart(rawCookies, i)
		i = next
		if part == "" {
			continue
		}

		cookieName, eq, ok := parseCookieName(part)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrInvalidCookieHeader, part)
		}
		if cookieName != name {
			continue
		}

		cookieValue := trimLeftCookieWhitespace(part[eq+1:])
		// Request cookies do not carry response-only security attributes.
		return &http.Cookie{ //nolint:gosec // parsed request cookie
			Name:  cookieName,
			Value: cookieValue,
		}, nil
	}

	return nil, nil
}

// Parse converts a raw Cookie header into []*http.Cookie.
//
// Invalid fragments are skipped because this API does not expose parse errors.
func Parse(rawCookies string) []*http.Cookie {
	if rawCookies == "" {
		return []*http.Cookie{}
	}

	var (
		backing []http.Cookie
		cookies []*http.Cookie
	)

	for i := 0; i < len(rawCookies); {
		part, next := nextCookiePart(rawCookies, i)
		if part == "" {
			i = next
			continue
		}

		name, eq, ok := parseCookieName(part)
		if !ok {
			i = next
			continue
		}
		value := trimLeftCookieWhitespace(part[eq+1:])

		if backing == nil {
			// At most strings.Count(rawCookies[next:], ";")+2 valid cookies remain
			// including the current part; backing will never reallocate.
			est := 1
			if next < len(rawCookies) {
				est += strings.Count(rawCookies[next:], ";") + 1
			}
			backing = make([]http.Cookie, 0, est)
			cookies = make([]*http.Cookie, 0, est)
		}

		// Request cookies do not carry response-only security attributes.
		backing = append(
			backing,
			http.Cookie{Name: name, Value: value}, //nolint:gosec // parsed request cookie
		)
		cookies = append(cookies, &backing[len(backing)-1])
		i = next
	}

	if len(cookies) == 0 {
		return []*http.Cookie{}
	}
	return cookies
}

// Format converts cookies to their String form.
func Format(cookies []*http.Cookie) []string {
	if len(cookies) == 0 {
		return []string{}
	}

	totalPlainBytes := 0
	nonNilCount := 0
	allPlain := true
	for _, item := range cookies {
		if item == nil {
			continue
		}
		nonNilCount++
		if allPlain {
			if isPlainRequestCookie(item) {
				totalPlainBytes += len(item.Name) + 1 + len(item.Value)
			} else {
				allPlain = false
			}
		}
	}

	if nonNilCount == 0 {
		return []string{}
	}

	rawCookies := make([]string, 0, nonNilCount)
	if allPlain {
		var sb strings.Builder
		sb.Grow(totalPlainBytes)
		for _, item := range cookies {
			if item == nil {
				continue
			}
			sb.WriteString(item.Name)
			sb.WriteByte('=')
			sb.WriteString(item.Value)
		}
		packed := sb.String()
		offset := 0
		for _, item := range cookies {
			if item == nil {
				continue
			}
			end := offset + len(item.Name) + 1 + len(item.Value)
			rawCookies = append(rawCookies, packed[offset:end])
			offset = end
		}
		return rawCookies
	}

	for _, item := range cookies {
		if item == nil {
			continue
		}
		if isPlainRequestCookie(item) {
			rawCookies = append(rawCookies, item.Name+"="+item.Value)
		} else {
			rawCookies = append(rawCookies, item.String())
		}
	}
	return rawCookies
}

func isPlainRequestCookie(c *http.Cookie) bool {
	if c.Name == "" ||
		c.Quoted ||
		c.Path != "" ||
		c.Domain != "" ||
		!c.Expires.IsZero() ||
		c.MaxAge != 0 ||
		c.Secure ||
		c.HttpOnly ||
		c.SameSite != 0 ||
		c.Partitioned {
		return false
	}

	for i := 0; i < len(c.Name); i++ {
		if cookieCharTable[c.Name[i]]&cookieNameCharBit == 0 {
			return false
		}
	}
	for i := 0; i < len(c.Value); i++ {
		if cookieCharTable[c.Value[i]]&cookieValueCharBit == 0 {
			return false
		}
	}
	return true
}

func nextCookiePart(raw string, start int) (string, int) {
	n := len(raw)
	for start < n {
		c := raw[start]
		if c != ';' && c != ' ' && c != '\t' {
			break
		}
		start++
	}
	if start >= n {
		return "", n
	}

	var end, next int
	if semi := strings.IndexByte(raw[start:], ';'); semi >= 0 {
		end = start + semi
		next = end + 1
	} else {
		end = n
		next = n
	}

	return trimRightCookieWhitespace(raw[start:end]), next
}

func parseCookieName(part string) (string, int, bool) {
	eq := strings.IndexByte(part, '=')
	if eq <= 0 {
		return "", 0, false
	}
	return trimRightCookieWhitespace(part[:eq]), eq, true
}

func trimLeftCookieWhitespace(s string) string {
	start := 0
	for start < len(s) && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	return s[start:]
}

func trimRightCookieWhitespace(s string) string {
	end := len(s)
	for end > 0 && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[:end]
}
