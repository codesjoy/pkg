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

// Package xcrypto provides cryptographic functions for HMAC-SHA256 operations.
//
// This package offers a simplified interface for computing HMAC-SHA256 hashes,
// which are commonly used for:
//   - Message authentication
//   - API signature verification
//   - Token generation and validation
//   - Data integrity verification
//
// Security Best Practices:
//   - Always use cryptographically secure random key generators (crypto/rand)
//   - Key length should be at least 32 bytes (256 bits) for HMAC-SHA256
//   - Never hardcode keys in source code
//   - Use timing-safe comparison when verifying HMAC values (use hmac.Equal)
//   - Rotate keys periodically in production systems
package xcrypto

import (
	"crypto/sha256"
	"hash"
	"sync"
)

type hmacSHA256State struct {
	inner  hash.Hash
	outer  hash.Hash
	ipad   [sha256.BlockSize]byte
	opad   [sha256.BlockSize]byte
	sumBuf [sha256.Size]byte
}

var hmacSHA256Pool = sync.Pool{
	New: func() any {
		return &hmacSHA256State{
			inner: sha256.New(),
			outer: sha256.New(),
		}
	},
}

// HMACSHA256 computes a HMAC-SHA256 hash of the data using the provided key.
//
// HMAC (Hash-based Message Authentication Code) provides both data integrity
// and authentication using a shared secret key. The SHA256 hash function
// produces a 32-byte (256-bit) output.
//
// Parameters:
//   - key: The secret key for HMAC. Should be at least 32 bytes for security.
//   - data: The message data to authenticate. Can be empty.
//
// Returns:
//   - []byte: The 32-byte HMAC-SHA256 digest.
//
// Note: For timing-safe verification, always use hmac.Equal() to compare
// HMAC values to prevent timing attacks. For zero-allocation hot paths,
// prefer AppendHMACSHA256 with a preallocated destination buffer.
func HMACSHA256(key []byte, data []byte) []byte {
	return AppendHMACSHA256(make([]byte, 0, sha256.Size), key, data)
}

// AppendHMACSHA256 computes the HMAC-SHA256 digest of data using key,
// appends the 32-byte result to dst, and returns the extended slice.
//
// When dst has at least 32 bytes of remaining capacity (for example,
// var buf [32]byte; mac := AppendHMACSHA256(buf[:0], key, data)),
// AppendHMACSHA256 performs zero heap allocations.
func AppendHMACSHA256(dst, key, data []byte) []byte {
	st := hmacSHA256Pool.Get().(*hmacSHA256State)
	st.inner.Reset()
	st.outer.Reset()

	if len(key) > sha256.BlockSize {
		_, _ = st.outer.Write(key)
		key = st.outer.Sum(st.sumBuf[:0])
		st.outer.Reset()
	}

	for i := range st.ipad {
		st.ipad[i] = 0x36
		st.opad[i] = 0x5c
	}
	for i, b := range key {
		st.ipad[i] ^= b
		st.opad[i] ^= b
	}

	_, _ = st.inner.Write(st.ipad[:])
	_, _ = st.inner.Write(data)
	innerDigest := st.inner.Sum(st.sumBuf[:0])

	_, _ = st.outer.Write(st.opad[:])
	_, _ = st.outer.Write(innerDigest)
	out := st.outer.Sum(dst)

	// Scrub key-derived state before returning the object to the pool.
	clear(st.ipad[:])
	clear(st.opad[:])
	clear(st.sumBuf[:])
	st.inner.Reset()
	st.outer.Reset()
	hmacSHA256Pool.Put(st)

	return out
}
