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
	"math"
	"reflect"
	"sync"

	"gorm.io/gorm"
)

var (
	// emptySession is a shared read-only session config used to isolate pagination
	// and single-row queries from mutating the caller's *gorm.DB statement in place.
	emptySession gorm.Session

	// modelPrototypeCache caches zero-value element pointer prototypes (*T) keyed by
	// the container pointer reflect.Type (*[]T, *[]*T, *map[K]T, *map[K]*T) so GORM
	// count queries incur zero reflection heap allocations after the first lookup.
	modelPrototypeCache sync.Map
)

// PaginationParam defines parameters for paginated queries.
type PaginationParam struct {
	Pagination bool   // Whether to enable pagination.
	OnlyCount  bool   // Whether to only return the total count.
	NoCount    bool   // Whether to skip the count query.
	Current    uint32 // Current page number (1-based).
	PageSize   uint32 // Number of rows per page.
}

// GetCurrent returns the current page number.
func (a PaginationParam) GetCurrent() uint32 {
	return a.Current
}

// GetPageSize returns the page size, defaulting to 100 if unset.
func (a PaginationParam) GetPageSize() uint32 {
	if a.PageSize == 0 {
		return 100
	}
	return a.PageSize
}

// PaginationResult contains pagination metadata returned by WrapPageQuery.
type PaginationResult struct {
	Total    uint32 // Total number of matching rows.
	Current  uint32 // Current page number.
	PageSize uint32 // Number of rows per page.
}

// WrapPageQuery executes a query with optional pagination.
// Depending on PaginationParam settings, it either returns all results,
// only the count, or a paginated subset with pagination metadata.
// The provided *gorm.DB session is not mutated in place and can be safely reused.
func WrapPageQuery(db *gorm.DB, pp PaginationParam, out any) (*PaginationResult, error) {
	if pp.OnlyCount {
		count, err := countRows(db, out)
		if err != nil {
			return nil, err
		}
		return &PaginationResult{Total: saturateUint32(count)}, nil
	}

	if !pp.Pagination {
		if err := statementContextErr(db); err != nil {
			return nil, NewPaginationError("find", err)
		}
		if err := db.Session(&emptySession).Find(out).Error; err != nil {
			return nil, NewPaginationError("find", err)
		}
		return nil, nil
	}

	total, err := findPage(db, pp, out)
	if err != nil {
		return nil, err
	}

	return &PaginationResult{
		Total:    saturateUint32(total),
		Current:  pp.GetCurrent(),
		PageSize: pp.GetPageSize(),
	}, nil
}

// findPage executes a paginated query: counts total rows, then fetches the requested page.
func findPage(db *gorm.DB, pp PaginationParam, out any) (int64, error) {
	var count int64
	if !pp.NoCount {
		var err error
		count, err = countRows(db, out)
		if err != nil {
			return 0, err
		}
		if count == 0 {
			return 0, nil
		}
	}

	if err := statementContextErr(db); err != nil {
		return count, NewPaginationError("find", err)
	}

	queryDB := db.Session(&emptySession)
	current, pageSize := pp.GetCurrent(), pp.GetPageSize()
	if current > 0 && pageSize > 0 {
		queryDB = queryDB.Offset(pageOffset(current, pageSize)).Limit(int(pageSize))
	} else if pageSize > 0 {
		queryDB = queryDB.Limit(int(pageSize))
	}

	if err := queryDB.Find(out).Error; err != nil {
		return count, NewPaginationError("find", err)
	}
	return count, nil
}

// FindOne fetches a single row ordered by primary key.
// It returns (false, nil) when no record is found.
func FindOne(db *gorm.DB, out any) (bool, error) {
	if err := statementContextErr(db); err != nil {
		return false, err
	}

	if err := db.First(out).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// countRows determines the total number of rows for the given query in an isolated session.
func countRows(db *gorm.DB, out any) (int64, error) {
	table, err := resolveCountModel(out)
	if err != nil {
		return 0, NewPaginationError("model", err)
	}
	if err := statementContextErr(db); err != nil {
		return 0, NewPaginationError("count", err)
	}

	countDB := db.Session(&emptySession)
	if !hasExplicitTableOrModel(countDB) {
		countDB = countDB.Model(table)
	}

	var count int64
	if err := countDB.Count(&count).Error; err != nil {
		return 0, NewPaginationError("count", err)
	}
	return count, nil
}

// resolveCountModel validates that rowsSlicePtr is a non-nil pointer to a slice or map
// and returns a cached zero-value pointer prototype of its underlying element type.
func resolveCountModel(rowsSlicePtr any) (any, error) {
	if rowsSlicePtr == nil {
		return nil, ErrInvalidSliceType
	}

	rv := reflect.ValueOf(rowsSlicePtr)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, ErrInvalidSliceType
	}

	ptrType := rv.Type()
	if cached, ok := modelPrototypeCache.Load(ptrType); ok {
		return cached, nil
	}

	containerType := ptrType.Elem()
	if containerType.Kind() != reflect.Slice && containerType.Kind() != reflect.Map {
		return nil, ErrInvalidSliceType
	}

	elemType := containerType.Elem()
	if elemType.Kind() == reflect.Pointer {
		elemType = elemType.Elem()
	}

	prototype := reflect.New(elemType).Interface()
	actual, _ := modelPrototypeCache.LoadOrStore(ptrType, prototype)
	return actual, nil
}

func hasExplicitTableOrModel(db *gorm.DB) bool {
	if db == nil || db.Statement == nil {
		return false
	}
	return db.Statement.Model != nil ||
		db.Statement.Table != "" ||
		db.Statement.TableExpr != nil
}

func statementContextErr(db *gorm.DB) error {
	if db != nil && db.Statement != nil && db.Statement.Context != nil {
		return db.Statement.Context.Err()
	}
	return nil
}

func pageOffset(current, pageSize uint32) int {
	if current <= 1 || pageSize == 0 {
		return 0
	}
	offset := int64(current-1) * int64(pageSize)
	if offset > int64(math.MaxInt) {
		return math.MaxInt
	}
	return int(offset)
}

func saturateUint32(v int64) uint32 {
	if v <= 0 {
		return 0
	}
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
