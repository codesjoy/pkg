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
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/sharding"
)

// Test model
type User struct {
	ID   uint   `gorm:"primaryKey"`
	Name string `gorm:"size:255"`
	Age  int    `gorm:"index"`
}

func TestWrapPageQuery_OnlyCount(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data
	users := []User{
		{Name: "Alice", Age: 30},
		{Name: "Bob", Age: 25},
		{Name: "Charlie", Age: 35},
	}
	for _, u := range users {
		err = db.Create(&u).Error
		require.NoError(t, err)
	}

	// Test OnlyCount
	var result []User
	pp := PaginationParam{
		OnlyCount: true,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Equal(t, uint32(3), res.Total)
	assert.Equal(t, uint32(0), res.Current)
	assert.Equal(t, uint32(0), res.PageSize)
	assert.Empty(t, result, "Result slice should be empty when OnlyCount is true")
}

func TestWrapPageQuery_NoPagination(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data
	users := []User{
		{Name: "Alice", Age: 30},
		{Name: "Bob", Age: 25},
	}
	for _, u := range users {
		err = db.Create(&u).Error
		require.NoError(t, err)
	}

	// Test without pagination
	var result []User
	pp := PaginationParam{
		Pagination: false,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Nil(t, res, "Result should be nil when pagination is disabled")
	assert.Len(t, result, 2, "Should return all users")
}

func TestWrapPageQuery_WithPagination(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data
	for i := 1; i <= 25; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(t, err)
	}

	// Test pagination: page 2, page size 10
	var result []User
	pp := PaginationParam{
		Pagination: true,
		Current:    2,
		PageSize:   10,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Equal(t, uint32(25), res.Total)
	assert.Equal(t, uint32(2), res.Current)
	assert.Equal(t, uint32(10), res.PageSize)
	assert.Len(t, result, 10, "Should return 10 users")
}

func TestWrapPageQuery_DefaultPageSize(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data
	for i := 1; i <= 150; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(t, err)
	}

	// Test with PageSize = 0 (should use default 100)
	var result []User
	pp := PaginationParam{
		Pagination: true,
		Current:    1,
		PageSize:   0,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Equal(t, uint32(100), res.PageSize)
	assert.Len(t, result, 100, "Should return 100 users (default page size)")
}

func TestWrapPageQuery_NoCount(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data
	for i := 1; i <= 10; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(t, err)
	}

	// Test with NoCount = true
	var result []User
	pp := PaginationParam{
		Pagination: true,
		NoCount:    true,
		Current:    1,
		PageSize:   5,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Equal(t, uint32(0), res.Total, "Total should be 0 when NoCount is true")
	assert.Len(t, result, 5, "Should still return 5 users")
}

func TestWrapPageQuery_EmptyResult(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Test pagination with no data
	var result []User
	pp := PaginationParam{
		Pagination: true,
		Current:    1,
		PageSize:   10,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Equal(t, uint32(0), res.Total)
	assert.Empty(t, result)
}

func TestWrapPageQuery_Offset(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data with known ages
	for i := 1; i <= 10; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(t, err)
	}

	// Test offset with PageSize but Current = 0
	var result []User
	pp := PaginationParam{
		Pagination: true,
		Current:    0,
		PageSize:   5,
	}
	res, err := WrapPageQuery(db, pp, &result)
	require.NoError(t, err)
	assert.Len(t, result, 5, "Should return first 5 users")
	assert.Equal(t, uint32(10), res.Total)
}

func TestFindOne_Exists(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test user
	user := User{Name: "Alice", Age: 30}
	err = db.Create(&user).Error
	require.NoError(t, err)

	// Find the user
	var found User
	exists, err := FindOne(db.Where("name = ?", "Alice"), &found)
	require.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, "Alice", found.Name)
	assert.Equal(t, 30, found.Age)
}

func TestFindOne_NotExists(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Try to find non-existent user
	var found User
	exists, err := FindOne(db.Where("name = ?", "NonExistent"), &found)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestFindOne_WithError(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Invalid query should return error
	var found User
	_, err = FindOne(db.Where("invalid_column = ?", "test"), &found)
	assert.Error(t, err)
}

func TestPaginationParam_GetCurrent(t *testing.T) {
	pp := PaginationParam{Current: 5}
	assert.Equal(t, uint32(5), pp.GetCurrent())
}

func TestPaginationParam_GetPageSize_Default(t *testing.T) {
	pp := PaginationParam{PageSize: 0}
	assert.Equal(t, uint32(100), pp.GetPageSize(), "Default page size should be 100")
}

func TestPaginationParam_GetPageSize_Custom(t *testing.T) {
	pp := PaginationParam{PageSize: 25}
	assert.Equal(t, uint32(25), pp.GetPageSize())
}

func TestWrapPageQuery_InvalidSlice(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	// Pass non-slice value (should error from rowSliceElement)
	pp := PaginationParam{
		OnlyCount: true,
	}
	var result User // Not a slice
	_, err = WrapPageQuery(db, pp, &result)
	assert.Error(t, err)
	assert.True(t, IsPaginationError(err))
	assert.True(t, IsInvalidSliceType(err))

	var pgErr *PaginationError
	require.True(t, errors.As(err, &pgErr))
	assert.Equal(t, "model", pgErr.Operation)
}

func TestWrapPageQuery_WithQuery(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Insert test data
	for i := 1; i <= 10; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(t, err)
	}

	// Test pagination with query condition
	var result []User
	pp := PaginationParam{
		Pagination: true,
		Current:    1,
		PageSize:   5,
	}

	// Only get users with Age >= 6
	query := db.Where("age >= ?", 6)
	res, err := WrapPageQuery(query, pp, &result)
	require.NoError(t, err)
	assert.Equal(t, uint32(5), res.Total, "Should find 5 users with age >= 6")
	assert.Len(t, result, 5)

	// Verify ages
	for _, u := range result {
		assert.GreaterOrEqual(t, u.Age, 6)
	}
}

func TestWrapPageQuery_ErrorHandling(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	err = db.AutoMigrate(&User{})
	require.NoError(t, err)

	// Close the database to induce errors
	sqlDB, _ := db.DB()
	sqlDB.Close()

	var result []User
	pp := PaginationParam{
		OnlyCount: true,
	}
	_, err = WrapPageQuery(db, pp, &result)
	assert.Error(t, err, "Should return error when database is closed")
	assert.True(t, IsPaginationError(err))

	var pgErr *PaginationError
	require.True(t, errors.As(err, &pgErr))
	assert.Equal(t, "count", pgErr.Operation)
}

func TestResolveCountModel(t *testing.T) {
	tests := []struct {
		name    string
		input   any
		wantErr bool
	}{
		{name: "pointer to slice of structs", input: &[]User{}, wantErr: false},
		{name: "pointer to slice of struct pointers", input: &[]*User{}, wantErr: false},
		{name: "pointer to map of structs", input: &map[string]User{}, wantErr: false},
		{name: "pointer to map of struct pointers", input: &map[int]*User{}, wantErr: false},
		{name: "pointer to slice of maps", input: &[]map[string]any{}, wantErr: false},
		{name: "nil interface", input: nil, wantErr: true},
		{name: "typed nil slice pointer", input: (*[]User)(nil), wantErr: true},
		{name: "non-pointer slice", input: []User{}, wantErr: true},
		{name: "pointer to struct", input: &User{}, wantErr: true},
		{name: "pointer to int", input: new(int), wantErr: true},
		{name: "plain string", input: "invalid", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveCountModel(tt.input)
			if tt.wantErr {
				assert.ErrorIs(t, err, ErrInvalidSliceType)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, got)
		})
	}
}

func TestWrapPageQuery_ReusableQuerySessionIsolation(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&User{}))

	for i := 1; i <= 15; i++ {
		require.NoError(t, db.Create(&User{Name: "User", Age: i}).Error)
	}

	baseQuery := db.Where("age >= ?", 6).Order("age ASC")

	var page2 []User
	res2, err := WrapPageQuery(baseQuery, PaginationParam{
		Pagination: true,
		Current:    2,
		PageSize:   4,
	}, &page2)
	require.NoError(t, err)
	assert.Equal(t, uint32(10), res2.Total)
	require.Len(t, page2, 4)
	assert.Equal(t, 10, page2[0].Age)

	// Reusing the exact same baseQuery without pagination must NOT inherit LIMIT/OFFSET from page2.
	var allMatching []User
	resAll, err := WrapPageQuery(baseQuery, PaginationParam{Pagination: false}, &allMatching)
	require.NoError(t, err)
	assert.Nil(t, resAll)
	assert.Len(t, allMatching, 10)
}

func TestWrapPageQuery_DTOProjectionAndCustomTableMap(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&User{}))

	for i := 1; i <= 6; i++ {
		require.NoError(t, db.Create(&User{Name: "U", Age: i * 10}).Error)
	}

	type UserSummaryDTO struct {
		ID   uint
		Name string
	}

	var dtos []UserSummaryDTO
	res, err := WrapPageQuery(
		db.Model(&User{}).Select("id, name").Where("age >= ?", 30).Order("id ASC"),
		PaginationParam{Pagination: true, Current: 1, PageSize: 2},
		&dtos,
	)
	require.NoError(t, err)
	assert.Equal(t, uint32(4), res.Total)
	assert.Len(t, dtos, 2)

	var mapRows []map[string]any
	resMap, err := WrapPageQuery(
		db.Table("users").Where("age >= ?", 50),
		PaginationParam{Pagination: true, Current: 1, PageSize: 5},
		&mapRows,
	)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), resMap.Total)
	assert.Len(t, mapRows, 2)
}

func TestWrapPageQuery_WithSharding(t *testing.T) {
	db, err := New(
		sqlite.Open(":memory:"),
		WithSharding(sharding.Config{
			ShardingKey:         "user_id",
			NumberOfShards:      4,
			PrimaryKeyGenerator: sharding.PKSnowflake,
		}, &ShardingOrder{}),
	)
	require.NoError(t, err)
	createShardingTables(t, db, "orders", 4)

	for i := 0; i < 5; i++ {
		require.NoError(t, db.Create(&ShardingOrder{UserID: 9, Product: "item"}).Error)
	}

	var page []ShardingOrder
	res, err := WrapPageQuery(
		db.Where("user_id = ?", int64(9)),
		PaginationParam{Pagination: true, Current: 1, PageSize: 2},
		&page,
	)
	require.NoError(t, err)
	assert.Equal(t, uint32(5), res.Total)
	assert.Len(t, page, 2)
}

func TestCRUD_ExpiredContextFastFail(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&User{}))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var list []User
	_, err = WrapPageQuery(db.WithContext(ctx), PaginationParam{
		Pagination: true,
		Current:    1,
		PageSize:   10,
	}, &list)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, IsPaginationError(err))

	_, err = WrapPageQuery(db.WithContext(ctx), PaginationParam{Pagination: false}, &list)
	require.ErrorIs(t, err, context.Canceled)

	var one User
	found, err := FindOne(db.WithContext(ctx), &one)
	assert.False(t, found)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPaginationBoundsHelpers(t *testing.T) {
	assert.Equal(t, uint32(0), saturateUint32(-5))
	assert.Equal(t, uint32(42), saturateUint32(42))
	assert.Equal(t, uint32(math.MaxUint32), saturateUint32(int64(math.MaxUint32)+100))

	assert.Equal(t, 0, pageOffset(0, 20))
	assert.Equal(t, 0, pageOffset(1, 20))
	assert.Equal(t, 0, pageOffset(3, 0))
	assert.Equal(t, 40, pageOffset(3, 20))
}

func BenchmarkResolveCountModel_Cached(b *testing.B) {
	input := &[]User{}
	_, err := resolveCountModel(input)
	require.NoError(b, err)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = resolveCountModel(input)
	}
}

// Benchmark tests
func BenchmarkWrapPageQuery_WithCount(b *testing.B) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(b, err)

	err = db.AutoMigrate(&User{})
	require.NoError(b, err)

	// Insert test data
	for i := 0; i < 1000; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(b, err)
	}

	pp := PaginationParam{
		Pagination: true,
		Current:    1,
		PageSize:   50,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var result []User
		_, _ = WrapPageQuery(db, pp, &result)
	}
}

func BenchmarkWrapPageQuery_NoCount(b *testing.B) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(b, err)

	err = db.AutoMigrate(&User{})
	require.NoError(b, err)

	// Insert test data
	for i := 0; i < 1000; i++ {
		user := User{Name: "User", Age: i}
		err = db.Create(&user).Error
		require.NoError(b, err)
	}

	pp := PaginationParam{
		Pagination: true,
		NoCount:    true,
		Current:    1,
		PageSize:   50,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var result []User
		_, _ = WrapPageQuery(db, pp, &result)
	}
}

func BenchmarkFindOne(b *testing.B) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(b, err)

	err = db.AutoMigrate(&User{})
	require.NoError(b, err)

	user := User{Name: "Alice", Age: 30}
	err = db.Create(&user).Error
	require.NoError(b, err)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var found User
		_, _ = FindOne(db.Where("name = ?", "Alice"), &found)
	}
}
