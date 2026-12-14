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

package xcrypto

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"testing"
)

func TestHMACSHA256_KnownVectors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  []byte
		data []byte
		want string
	}{
		{
			name: "RFC4231 case 1",
			key:  bytesRepeat(0x0b, 20),
			data: []byte("Hi There"),
			want: "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
		},
		{
			name: "RFC4231 case 2",
			key:  []byte("Jefe"),
			data: []byte("what do ya want for nothing?"),
			want: "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
		},
		{
			name: "RFC4231 case 3",
			key:  bytesRepeat(0xaa, 20),
			data: bytesRepeat(0xdd, 50),
			want: "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe",
		},
		{
			name: "RFC4231 case 6 (key > 64 bytes)",
			key:  bytesRepeat(0xaa, 131),
			data: []byte("Test Using Larger Than Block-Size Key - Hash Key First"),
			want: "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
		},
		{
			name: "RFC4231 case 7 (key > 64 bytes and large data)",
			key:  bytesRepeat(0xaa, 131),
			data: []byte(
				"This is a test using a larger than block-size key and a larger than block-size data. The key needs to be hashed before being used by the HMAC algorithm.",
			),
			want: "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2",
		},
		{
			name: "empty key and empty data",
			key:  nil,
			data: nil,
			want: "b613679a0814d9ec772f95d778c35fc5ff1697c493715653c6c712144292c5ad",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := HMACSHA256(tc.key, tc.data)
			gotHex := hex.EncodeToString(got)
			if gotHex != tc.want {
				t.Fatalf("HMACSHA256() = %s, want %s", gotHex, tc.want)
			}

			var stackBuf [sha256.Size]byte
			appended := AppendHMACSHA256(stackBuf[:0], tc.key, tc.data)
			if !hmac.Equal(got, appended) {
				t.Fatalf("AppendHMACSHA256() = %x, want %x", appended, got)
			}
		})
	}
}

func TestAppendHMACSHA256_PreservesPrefixAndZeroAlloc(t *testing.T) {
	key := []byte("32-byte-secret-key-1234567890abcd")
	data := []byte("message")

	prefix := []byte("sha256=")
	buf := make([]byte, len(prefix), len(prefix)+sha256.Size)
	copy(buf, prefix)

	got := AppendHMACSHA256(buf, key, data)
	if !bytes.HasPrefix(got, prefix) {
		t.Fatalf("AppendHMACSHA256() did not preserve prefix: %x", got)
	}
	want := HMACSHA256(key, data)
	if !hmac.Equal(got[len(prefix):], want) {
		t.Fatalf("AppendHMACSHA256() digest = %x, want %x", got[len(prefix):], want)
	}

	var stackBuf [sha256.Size]byte
	allocs := testing.AllocsPerRun(100, func() {
		_ = AppendHMACSHA256(stackBuf[:0], key, data)
	})
	if allocs != 0 {
		t.Fatalf("AppendHMACSHA256() allocs = %v, want 0", allocs)
	}
}

func TestHMACSHA256_Concurrent(t *testing.T) {
	t.Parallel()

	const workers = 16
	const iterations = 100
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			key := bytesRepeat(byte(w+1), 20+w*5)
			data := bytesRepeat(byte(w+10), 32+w)
			std := hmac.New(sha256.New, key)
			_, _ = std.Write(data)
			want := std.Sum(nil)

			for i := 0; i < iterations; i++ {
				got := HMACSHA256(key, data)
				if !hmac.Equal(got, want) {
					t.Errorf("concurrent HMACSHA256 mismatch at worker %d", w)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestHMACSHA256_Deterministic(t *testing.T) {
	t.Parallel()

	key := []byte("secret-key")
	data := []byte("message")

	got1 := HMACSHA256(key, data)
	got2 := HMACSHA256(key, data)

	if !hmac.Equal(got1, got2) {
		t.Fatal("HMACSHA256() should be deterministic")
	}
}

func TestHMACSHA256_DifferentInputs(t *testing.T) {
	t.Parallel()

	key := []byte("secret-key")
	data1 := []byte("message-1")
	data2 := []byte("message-2")

	got1 := HMACSHA256(key, data1)
	got2 := HMACSHA256(key, data2)

	if hmac.Equal(got1, got2) {
		t.Fatal("different messages must produce different MAC values")
	}
}

func BenchmarkHMACSHA256_Small(b *testing.B) {
	key := []byte("32-byte-secret-key-1234567890abcd")
	data := []byte("message")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = HMACSHA256(key, data)
	}
}

func BenchmarkAppendHMACSHA256_Small(b *testing.B) {
	key := []byte("32-byte-secret-key-1234567890abcd")
	data := []byte("message")
	var dst [sha256.Size]byte
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = AppendHMACSHA256(dst[:0], key, data)
	}
}

func BenchmarkHMACSHA256_Medium(b *testing.B) {
	key := []byte("32-byte-secret-key-1234567890abcd")
	data := make([]byte, 1024)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = HMACSHA256(key, data)
	}
}

func BenchmarkHMACSHA256_Large(b *testing.B) {
	key := []byte("32-byte-secret-key-1234567890abcd")
	data := make([]byte, 102400)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = HMACSHA256(key, data)
	}
}

func bytesRepeat(v byte, n int) []byte {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = v
	}
	return buf
}
