package orm

import (
	"encoding/json"
	"reflect"
)

// SerializeFields marshals all registered serialized fields (Foo → Foo_).
// Called automatically before Put().
//
// For each pair in Meta.Serialized:
//   - Marshal the JSON field value to a JSON string
//   - Store the string in the underscore field
func SerializeFields(entity any) error {
	val := reflect.ValueOf(entity)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}
	meta, ok := LookupType(val.Type())
	if !ok || len(meta.serializedFields) == 0 {
		return nil
	}
	return serializeFieldsVal(val, meta)
}

func serializeFieldsWithMeta(entity any, meta *Meta) error {
	val := reflect.ValueOf(entity)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}
	return serializeFieldsVal(val, meta)
}

func serializeFieldsVal(val reflect.Value, meta *Meta) error {
	for i := range meta.serializedFields {
		pair := &meta.serializedFields[i]
		jf := val.Field(pair.JSONFieldIndex)
		sf := val.Field(pair.StorageFieldIdx)

		if !sf.CanSet() {
			continue
		}

		data, err := json.Marshal(jf.Interface())
		if err != nil {
			return err
		}

		sf.SetString(string(data))
	}
	return nil
}

// DeserializeFields unmarshals all registered serialized fields (Foo_ → Foo).
// Called automatically after Get/GetById.
//
// For each pair in Meta.Serialized:
//   - Read the string from the underscore field
//   - Unmarshal into the JSON field
func DeserializeFields(entity any) error {
	val := reflect.ValueOf(entity)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}
	meta, ok := LookupType(val.Type())
	if !ok || len(meta.serializedFields) == 0 {
		return nil
	}
	return deserializeFieldsVal(val, meta)
}

func deserializeFieldsWithMeta(entity any, meta *Meta) error {
	val := reflect.ValueOf(entity)
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
	}
	return deserializeFieldsVal(val, meta)
}

func deserializeFieldsVal(val reflect.Value, meta *Meta) error {
	for i := range meta.serializedFields {
		pair := &meta.serializedFields[i]
		jf := val.Field(pair.JSONFieldIndex)
		sf := val.Field(pair.StorageFieldIdx)

		if !jf.CanSet() {
			continue
		}

		raw := sf.String()
		if raw == "" || raw == "null" {
			continue
		}

		if jf.CanAddr() {
			jf.SetZero()
			if err := json.Unmarshal([]byte(raw), jf.Addr().Interface()); err != nil {
				return err
			}
			continue
		}

		target := reflect.New(jf.Type())
		if err := json.Unmarshal([]byte(raw), target.Interface()); err != nil {
			return err
		}

		jf.Set(target.Elem())
	}

	return nil
}
