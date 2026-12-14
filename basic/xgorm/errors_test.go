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

package xgorm

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSentinelErrors(t *testing.T) {
	assert.Equal(
		t,
		"invalid slice type: must be a pointer to slice or map",
		ErrInvalidSliceType.Error(),
	)
	assert.Equal(t, "sharding tables are required", ErrShardingTablesRequired.Error())
	assert.Equal(
		t,
		"prepare statement mode is not supported with sharding",
		ErrShardingPrepareStmtUnsupported.Error(),
	)
	assert.Equal(
		t,
		"dbresolver connection pool options require at least one dbresolver rule",
		ErrDBResolverNotConfigured.Error(),
	)
	assert.Equal(t, "query timeout cannot be negative", ErrInvalidQueryTimeout.Error())
}

func TestPaginationError(t *testing.T) {
	t.Run("with underlying error", func(t *testing.T) {
		underlying := errors.New("database connection failed")
		err := NewPaginationError("count", underlying)

		assert.Error(t, err)
		assert.Equal(
			t,
			"pagination error in count operation: database connection failed",
			err.Error(),
		)
		assert.Same(t, underlying, err.Unwrap())
		assert.True(t, IsPaginationError(err))
	})

	t.Run("without underlying error", func(t *testing.T) {
		err := &PaginationError{Operation: "find"}

		assert.Error(t, err)
		assert.Equal(t, "pagination error in find operation", err.Error())
		assert.Nil(t, err.Unwrap())
	})

	t.Run("errors.Is", func(t *testing.T) {
		underlying := errors.New("some error")
		err := NewPaginationError("find", underlying)

		assert.True(t, errors.Is(err, underlying))
		assert.True(t, IsPaginationError(err))
	})

	t.Run("errors.As", func(t *testing.T) {
		underlying := errors.New("test error")
		err := NewPaginationError("offset", underlying)

		var pgErr *PaginationError
		require.True(t, errors.As(err, &pgErr))
		assert.Equal(t, "offset", pgErr.Operation)
		assert.Same(t, underlying, pgErr.Err)
	})
}

func TestErrorHelperFunctions(t *testing.T) {
	t.Run("IsInvalidSliceType", func(t *testing.T) {
		assert.True(t, IsInvalidSliceType(ErrInvalidSliceType))
		assert.True(t, IsInvalidSliceType(fmt.Errorf("wrapped: %w", ErrInvalidSliceType)))
		assert.False(t, IsInvalidSliceType(ErrNilDatabase))
	})

	t.Run("IsPaginationError", func(t *testing.T) {
		err := NewPaginationError("count", errors.New("failed"))
		assert.True(t, IsPaginationError(err))
		assert.True(t, IsPaginationError(fmt.Errorf("wrapped: %w", err)))
		assert.False(t, IsPaginationError(errors.New("plain error")))
	})
}

func TestErrorWrappingChain(t *testing.T) {
	baseErr := errors.New("base error")
	pgErr := NewPaginationError("find", baseErr)
	wrapped1 := fmt.Errorf("level 1: %w", pgErr)
	wrapped2 := fmt.Errorf("level 2: %w", wrapped1)

	assert.True(t, errors.Is(wrapped2, baseErr))
	assert.True(t, IsPaginationError(wrapped2))

	var target *PaginationError
	require.True(t, errors.As(wrapped2, &target))
	assert.Equal(t, "find", target.Operation)
}

func BenchmarkIsInvalidSliceType(b *testing.B) {
	err := ErrInvalidSliceType
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = IsInvalidSliceType(err)
	}
}

func BenchmarkIsPaginationError(b *testing.B) {
	err := NewPaginationError("count", errors.New("test"))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = IsPaginationError(err)
	}
}
