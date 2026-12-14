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

// Package xmap provides helper functions for map manipulation.
package xmap

import (
	"fmt"
	"maps"
	"reflect"
	"strconv"
)

// MergeStringMap recursively merges source maps into dst.
//
// Behavior:
//   - Missing keys in dst are copied from src.
//   - For map[string]interface{} values, merge is recursive.
//   - For map[interface{}]interface{} values, keys are converted to strings before merge.
//   - If value types differ between dst and src, the source value is ignored.
func MergeStringMap(dst map[string]interface{}, src ...map[string]interface{}) {
	for _, item := range src {
		mergeStringMap(dst, item)
	}
}

func mergeStringMap(dest, src map[string]interface{}) {
	for sk, sv := range src {
		mergeEntry(dest, sk, sv)
	}
}

func mergeInterfaceMap(dest map[string]interface{}, src map[interface{}]interface{}) {
	for ik, sv := range src {
		mergeEntry(dest, formatKey(ik), sv)
	}
}

func mergeEntry(dest map[string]interface{}, sk string, sv interface{}) {
	tv, ok := dest[sk]
	if !ok {
		dest[sk] = sv
		return
	}

	switch ttv := tv.(type) {
	case map[string]interface{}:
		if tsv, ok := sv.(map[string]interface{}); ok {
			mergeStringMap(ttv, tsv)
		}
	case map[interface{}]interface{}:
		if tsv, ok := sv.(map[interface{}]interface{}); ok {
			stv := ToMapStringInterface(ttv)
			mergeInterfaceMap(stv, tsv)
			dest[sk] = stv
		}
	case string:
		if _, ok := sv.(string); ok {
			dest[sk] = sv
		}
	case int:
		if _, ok := sv.(int); ok {
			dest[sk] = sv
		}
	case bool:
		if _, ok := sv.(bool); ok {
			dest[sk] = sv
		}
	case float64:
		if _, ok := sv.(float64); ok {
			dest[sk] = sv
		}
	case int64:
		if _, ok := sv.(int64); ok {
			dest[sk] = sv
		}
	default:
		if reflect.TypeOf(sv) == reflect.TypeOf(tv) {
			dest[sk] = sv
		}
	}
}

// ToMapStringInterface converts map[interface{}]interface{} to map[string]interface{}.
func ToMapStringInterface(src map[interface{}]interface{}) map[string]interface{} {
	tgt := make(map[string]interface{}, len(src))
	for k, v := range src {
		tgt[formatKey(k)] = v
	}
	return tgt
}

func formatKey(k interface{}) string {
	switch v := k.(type) {
	case string:
		return v
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int16:
		return strconv.FormatInt(int64(v), 10)
	case int8:
		return strconv.FormatInt(int64(v), 10)
	case uint:
		return strconv.FormatUint(uint64(v), 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case uint32:
		return strconv.FormatUint(uint64(v), 10)
	case uint16:
		return strconv.FormatUint(uint64(v), 10)
	case uint8:
		return strconv.FormatUint(uint64(v), 10)
	case bool:
		return strconv.FormatBool(v)
	default:
		return fmt.Sprintf("%v", k)
	}
}

// CoverInterfaceMapToStringMap recursively normalizes nested maps to map[string]interface{}.
func CoverInterfaceMapToStringMap(src map[string]interface{}) {
	for k, v := range src {
		if nv, changed := normalizeValue(v); changed {
			src[k] = nv
		}
	}
}

func normalizeValue(v interface{}) (interface{}, bool) {
	switch item := v.(type) {
	case map[interface{}]interface{}:
		normalized := make(map[string]interface{}, len(item))
		for k, val := range item {
			nv, _ := normalizeValue(val)
			normalized[formatKey(k)] = nv
		}
		return normalized, true
	case map[string]interface{}:
		CoverInterfaceMapToStringMap(item)
		return v, false
	case []interface{}:
		for i, elem := range item {
			if nv, changed := normalizeValue(elem); changed {
				item[i] = nv
			}
		}
		return v, false
	default:
		return v, false
	}
}

// DeepSearchInMap returns the nested value at paths.
//
// When paths is empty, it returns a shallow copy of m.
// If any intermediate path is missing or non-map, it returns nil.
func DeepSearchInMap(m map[string]interface{}, paths ...string) interface{} {
	if len(paths) == 0 {
		if m == nil {
			return make(map[string]interface{})
		}
		return maps.Clone(m)
	}

	tmp := m
	for i, k := range paths {
		v, ok := tmp[k]
		if !ok {
			return nil
		}
		next, ok := v.(map[string]interface{})
		if !ok {
			if i != len(paths)-1 {
				return nil
			}
			return v
		}
		tmp = next
	}
	return tmp
}
