package orm

import (
	"reflect"
	"strconv"
	"time"
)

// ApplyDefaults sets default values on entity from:
// 1. orm:"default:value" struct tags (parsed at registration)
// 2. Defaulter interface (custom Defaults() method)
func ApplyDefaults[T any](entity *T) {
	meta, ok := LookupType(reflect.TypeFor[T]())
	if !ok {
		return
	}
	applyDefaultsWithMeta(entity, meta)
}

func applyDefaultsWithMeta[T any](entity *T, meta *Meta) {
	if len(meta.parsedDefaults) > 0 {
		val := reflect.ValueOf(entity).Elem()
		for i := range meta.parsedDefaults {
			d := &meta.parsedDefaults[i]
			f := val.Field(d.fieldIndex)
			if !f.CanSet() || !f.IsZero() {
				continue
			}
			applyParsedDefault(f, d)
		}
	}

	// Apply custom defaults function from registration
	if meta.DefaultsFn != nil {
		meta.DefaultsFn(entity)
	}

	// Apply Defaulter interface
	if d, ok := any(entity).(Defaulter); ok {
		d.Defaults()
	}
}

func applyParsedDefault(f reflect.Value, d *parsedDefault) {
	switch d.kind {
	case reflect.String:
		f.SetString(d.strVal)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if d.isDuration {
			f.SetInt(int64(d.durVal))
		} else {
			f.SetInt(d.intVal)
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		f.SetUint(d.uintVal)
	case reflect.Float32, reflect.Float64:
		f.SetFloat(d.floatVal)
	case reflect.Bool:
		f.SetBool(d.boolVal)
	}
}

// setFieldFromString sets a reflect.Value from a string representation.
func setFieldFromString(f reflect.Value, s string) {
	switch f.Kind() {
	case reflect.String:
		f.SetString(s)

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if f.Type() == reflect.TypeFor[time.Duration]() {
			d, err := time.ParseDuration(s)
			if err == nil {
				f.Set(reflect.ValueOf(d))
			}
			return
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err == nil {
			f.SetInt(n)
		}

	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(s, 10, 64)
		if err == nil {
			f.SetUint(n)
		}

	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(s, 64)
		if err == nil {
			f.SetFloat(n)
		}

	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err == nil {
			f.SetBool(b)
		}
	}
}
