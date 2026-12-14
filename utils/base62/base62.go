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

// Package base62 provides standard base62 encoding and decoding for int64 values.
package base62

import (
	"errors"
	"fmt"
	"math"
)

const (
	base               = uint64(62)
	maxDecodeBeforeMul = math.MaxInt64 / 62
	maxDecodeLastDigit = math.MaxInt64 % 62

	// Alphabet is the character set used by this package.
	Alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

var (
	// ErrNegativeNumber is returned when trying to encode a negative number.
	ErrNegativeNumber = errors.New("base62: negative numbers are not supported")
	// ErrEmptyString is returned when trying to decode an empty string.
	ErrEmptyString = errors.New("base62: empty string")
	// ErrInvalidCharacter is returned when decoding a string with non-base62 characters.
	ErrInvalidCharacter = errors.New("base62: invalid character")
	// ErrOverflow is returned when decoded value exceeds int64 range.
	ErrOverflow = errors.New("base62: value overflows int64")
)

var decodeTable = initDecodeTable()

func initDecodeTable() [256]int8 {
	var table [256]int8
	for i := range table {
		table[i] = -1
	}
	for i := 0; i < len(Alphabet); i++ {
		table[Alphabet[i]] = int8(i)
	}
	return table
}

// EncodeInt64 converts n to a base62 string using standard most-significant-digit-first order.
func EncodeInt64(n int64) (string, error) {
	if n < 0 {
		return "", ErrNegativeNumber
	}
	if n < 62 {
		return Alphabet[n : n+1], nil
	}

	var buf [11]byte
	idx := len(buf)
	un := uint64(n)
	for un >= base {
		idx--
		q := un / base
		buf[idx] = Alphabet[un-q*base]
		un = q
	}
	idx--
	buf[idx] = Alphabet[un]

	return string(buf[idx:]), nil
}

// DecodeInt64 converts a base62 string back to int64.
func DecodeInt64(s string) (int64, error) {
	n := len(s)
	if n == 0 {
		return 0, ErrEmptyString
	}

	var result int64
	// Up to 10 base62 digits cannot overflow int64 (62^10 - 1 < math.MaxInt64).
	fastEnd := min(n, 10)
	for i := 0; i < fastEnd; i++ {
		c := s[i]
		digit := decodeTable[c]
		if digit < 0 {
			return 0, fmt.Errorf("%w: %q at index %d", ErrInvalidCharacter, c, i)
		}
		result = result*62 + int64(digit)
	}

	for i := fastEnd; i < n; i++ {
		c := s[i]
		digit := decodeTable[c]
		if digit < 0 {
			return 0, fmt.Errorf("%w: %q at index %d", ErrInvalidCharacter, c, i)
		}

		d := int64(digit)
		if result > maxDecodeBeforeMul || (result == maxDecodeBeforeMul && d > maxDecodeLastDigit) {
			return 0, ErrOverflow
		}
		result = result*62 + d
	}

	return result, nil
}
