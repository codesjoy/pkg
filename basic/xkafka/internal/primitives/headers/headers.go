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

// Package headers provides zero-allocation case-insensitive Kafka header helpers
// and OpenTelemetry TextMapCarrier adapters for value and pointer header slices.
package headers

import (
	"strings"
	"unicode/utf8"

	"github.com/IBM/sarama"
)

// EqualFoldBytes reports whether byte slice b and string s are equal under
// Unicode case-folding, using a zero-allocation ASCII fast path.
func EqualFoldBytes(b []byte, s string) bool {
	if len(b) != len(s) {
		return bytesEqualFoldUnicode(b, s)
	}
	for i := 0; i < len(s); i++ {
		cb := b[i]
		cs := s[i]
		if cb >= utf8.RuneSelf || cs >= utf8.RuneSelf {
			return bytesEqualFoldUnicode(b, s)
		}
		if cb == cs {
			continue
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if 'A' <= cs && cs <= 'Z' {
			cs += 'a' - 'A'
		}
		if cb != cs {
			return false
		}
	}
	return true
}

func bytesEqualFoldUnicode(b []byte, s string) bool {
	for i := 0; i < len(b); i++ {
		if b[i] >= utf8.RuneSelf {
			return strings.EqualFold(string(b), s)
		}
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return strings.EqualFold(string(b), s)
		}
	}
	return false
}

// PtrCarrier adapts *[]*sarama.RecordHeader (consumer headers) to OpenTelemetry TextMapCarrier.
type PtrCarrier struct {
	Headers *[]*sarama.RecordHeader
}

// Get returns the value associated with key (case-insensitive).
func (c *PtrCarrier) Get(key string) string {
	if c == nil || c.Headers == nil {
		return ""
	}
	for _, header := range *c.Headers {
		if header == nil {
			continue
		}
		if EqualFoldBytes(header.Key, key) {
			return string(header.Value)
		}
	}
	return ""
}

// Set stores key-value pair (case-insensitive overwrite or append).
func (c *PtrCarrier) Set(key, value string) {
	if c == nil || c.Headers == nil {
		return
	}
	for _, header := range *c.Headers {
		if header == nil {
			continue
		}
		if EqualFoldBytes(header.Key, key) {
			header.Key = []byte(key)
			header.Value = []byte(value)
			return
		}
	}
	*c.Headers = append(*c.Headers, &sarama.RecordHeader{Key: []byte(key), Value: []byte(value)})
}

// Keys lists all header keys.
func (c *PtrCarrier) Keys() []string {
	if c == nil || c.Headers == nil {
		return nil
	}
	keys := make([]string, 0, len(*c.Headers))
	for _, header := range *c.Headers {
		if header == nil {
			continue
		}
		keys = append(keys, string(header.Key))
	}
	return keys
}

// ValueCarrier adapts *[]sarama.RecordHeader (producer headers) to OpenTelemetry TextMapCarrier.
type ValueCarrier struct {
	Headers *[]sarama.RecordHeader
}

// Get returns the value associated with key (case-insensitive).
func (c *ValueCarrier) Get(key string) string {
	if c == nil || c.Headers == nil {
		return ""
	}
	for idx := range *c.Headers {
		header := &(*c.Headers)[idx]
		if EqualFoldBytes(header.Key, key) {
			return string(header.Value)
		}
	}
	return ""
}

// Set stores key-value pair (case-insensitive overwrite or append).
func (c *ValueCarrier) Set(key, value string) {
	if c == nil || c.Headers == nil {
		return
	}
	for idx := range *c.Headers {
		header := &(*c.Headers)[idx]
		if EqualFoldBytes(header.Key, key) {
			header.Key = []byte(key)
			header.Value = []byte(value)
			return
		}
	}
	*c.Headers = append(*c.Headers, sarama.RecordHeader{Key: []byte(key), Value: []byte(value)})
}

// Keys lists all header keys.
func (c *ValueCarrier) Keys() []string {
	if c == nil || c.Headers == nil {
		return nil
	}
	keys := make([]string, 0, len(*c.Headers))
	for idx := range *c.Headers {
		keys = append(keys, string((*c.Headers)[idx].Key))
	}
	return keys
}
