package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
)

// entities.go is how rows of (id, data) become the records a caller asked for. It
// is the one reading of the `_entities` table, shared by the SQLite and PostgreSQL
// drivers: what differs between them is the statement, never the row.

// readEntities appends every (id, data) row to the slice dst points at, a record
// per row, and returns the keys in the same order. dst's element may be a value
// or a pointer to one.
func readEntities(rows *sql.Rows, kind, namespace string, dst any) ([]Key, error) {
	dstVal := reflect.ValueOf(dst)
	if dstVal.Kind() != reflect.Pointer || dstVal.Elem().Kind() != reflect.Slice {
		return nil, errors.New("db: dst must be a pointer to a slice")
	}

	sliceVal := dstVal.Elem()
	sliceType := sliceVal.Type()
	elemType := sliceType.Elem()
	isPointer := elemType.Kind() == reflect.Pointer
	if isPointer {
		elemType = elemType.Elem()
	}

	keys := make([]Key, 0, 16)
	for rows.Next() {
		var id string
		var data []byte
		if err := rows.Scan(&id, &data); err != nil {
			return nil, err
		}

		n := sliceVal.Len()
		if n == sliceVal.Cap() {
			newCap := max(16, n*2)
			grown := reflect.MakeSlice(sliceType, n, newCap)
			if n > 0 {
				reflect.Copy(grown, sliceVal)
			}
			sliceVal = grown
		}
		sliceVal = sliceVal.Slice(0, n+1)

		if isPointer {
			elem := reflect.New(elemType)
			if err := json.Unmarshal(data, elem.Interface()); err != nil {
				return nil, err
			}
			sliceVal.Index(n).Set(elem)
		} else {
			if err := json.Unmarshal(data, sliceVal.Index(n).Addr().Interface()); err != nil {
				return nil, err
			}
		}

		keys = append(keys, &sqlKey{kind: kind, stringID: id, namespace: namespace})
	}

	if len(keys) == 0 {
		keys = nil
	}
	dstVal.Elem().Set(sliceVal)
	return keys, rows.Err()
}

// placeEntities appends one record per key to the slice dst points at, in the
// order of keys: the record found under that key's id, or the element type's zero
// value where there is none.
func placeEntities(keys []Key, found map[string][]byte, dst any) error {
	dstVal := reflect.ValueOf(dst)
	if dstVal.Kind() != reflect.Pointer || dstVal.Elem().Kind() != reflect.Slice {
		return errors.New("db: dst must be a pointer to a slice")
	}

	sliceVal := dstVal.Elem()
	sliceType := sliceVal.Type()
	elemType := sliceType.Elem()
	isPointer := elemType.Kind() == reflect.Pointer
	if isPointer {
		elemType = elemType.Elem()
	}

	base := sliceVal.Len()
	total := base + len(keys)
	if sliceVal.Cap() < total {
		grown := reflect.MakeSlice(sliceType, total, total)
		if base > 0 {
			reflect.Copy(grown, sliceVal)
		}
		sliceVal = grown
	} else {
		sliceVal = sliceVal.Slice(0, total)
	}

	for i, k := range keys {
		data, ok := found[k.Encode()]
		if !ok {
			sliceVal.Index(base + i).SetZero()
			continue
		}
		if isPointer {
			elem := reflect.New(elemType)
			if err := json.Unmarshal(data, elem.Interface()); err != nil {
				return err
			}
			sliceVal.Index(base + i).Set(elem)
		} else {
			slot := sliceVal.Index(base + i)
			slot.SetZero()
			if err := json.Unmarshal(data, slot.Addr().Interface()); err != nil {
				return err
			}
		}
	}

	dstVal.Elem().Set(sliceVal)
	return nil
}
